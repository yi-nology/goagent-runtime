// dockeridem.go —— Docker 一步式作业的执行幂等（issue #121）。
//
// # 缺口与修法
//
// 修前一步式 Exec 每次调用都生成新容器名（"gak-" + 纳秒随机）：**创建请求
// 发出后若响应丢失**（超时/连接中断），Worker 看到失败并重试，重试生成
// **另一个**名字 ⇒ 引擎里同时存在两份执行同一业务动作的容器（副作用双施）。
// 「创建失败」在语义上无法区分「没建成」与「建成了但响应丢了」。
//
// kernel backend.Job.ExecutionID 的幂等契约（backend.go:「后端用它派生稳定
// 资源名并在创建前对账……不会产生第二份作业」）在三份实现里，唯独 Docker
// 一步式缺席——本文件把它接上，机制与 K8s 一步式（k8sjobidem.go）同一张：
//
//  1. 稳定 ExecutionID：容器名由它**确定性派生**（gak-job- 前缀 + 散列尾，
//     与 K8s 一步式作业名同一张派生表——同一业务动作在两个后端派生同名，
//     对账互不误伤），容器打 execution-id 标签（认人点）。
//  2. 对账先于创建：按派生名 inspect，已存在且执行标识相符 ⇒ 不发创建
//     请求，接管既有容器等它的终态（返回既有作业的结果，不是重跑）；
//     对账查询失败 / 命中同名但标识不符 ⇒ 拒绝创建（fail-closed，绝不
//     对着别人的容器等终态、更不动它）。
//  3. 创建落点分级：容器名被占（409）⇒ 对账与创建之间的竞态窗口，补一次
//     对账后接管（与 K8s 的 409 落点同一纪律）；**传输失败/5xx = 结果不明
//     ⇒ 不删容器**（可能已被并发重试接管并启动；删了会砍掉在跑的作业——
//     与 K8s 的 uncertain 落点同一 fail-safe 姿态）。
//
// 边界（如实声明）：本机制保证「同一执行标识同时只有一份容器在跑」；
// 上一份容器**完成后**的重试（已被清理）会创建新容器——跨进程的终态结果
// 持久化与业务级去重归宿主与 SideEffect 台账，本仓只兑现机制面。
//
// 删除归属：**对账命中方（重试者）负责收尾清理**——与 K8s 一步式对账路径
// 同一口径（谁对账命中谁收场；原创建者在「创建结果不明」时没有归属可收）。
package containerbackend

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"
)

// oneShotContainerName 一步式作业 → 引擎容器名。
//
// ExecutionID 非空 ⇒ 确定性派生（gak-job- 前缀 + 散列尾，与 K8s 一步式
// 作业名同一张派生表：同一业务动作在两个后端派生同名，对账互不误伤）；
// 空 ⇒ 纳秒随机名（非幂等路径，契约已声明：没有幂等键就没有幂等保证）。
func oneShotContainerName(executionID string) string {
	if executionID == "" {
		return "gak-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return k8sStableJobName(executionID)
}

// reconcileOneShotContainer 对账先于创建（一步式作业落法）：按派生名 inspect。
//
//   - 404 = 没有同标识容器 ⇒ 照常创建；
//   - 命中且执行标识相符 ⇒ 接管（true）：既有容器是本执行标识的作业
//     （原创建者创建完丢了应答），重试者等它的终态取结果，不重跑；
//   - 命中但执行标识不符 ⇒ 拒绝（可能是宿主自己的同名容器，绝不动）；
//   - 查询失败 ⇒ 拒绝创建（fail-closed：无法确认同标识作业是否已存在）。
//
// 判据（标签核对）与会话驻留面（reconcileSessionContainer）、K8s 一步式
// （k8sReconcileJob）同一套：执行标识是对象的认人点。
func (d *Docker) reconcileOneShotContainer(ctx context.Context, name, executionID string) (dockerContainerState, bool, error) {
	st, found, err := d.inspectByName(ctx, name)
	if err != nil {
		return dockerContainerState{}, false, errors.Wrap(ErrEngineCall,
			"containerbackend: 作业对账查询失败，拒绝创建（无法确认同标识作业是否已存在）: "+err.Error())
	}
	if !found {
		return dockerContainerState{}, false, nil
	}
	if err := containerOwnedBy(name, st.Labels, executionID); err != nil {
		return dockerContainerState{}, false, err
	}
	return st, true, nil
}

// containerOwnedBy 对账判据：命中对象是不是本执行标识的（execution-id
// 标签核对）。**一张判据两处用**（一步式作业面 / 会话驻留面），不新发明：
// 标签不符 ⇒ 拒绝，绝不对着别人的对象等终态、绝不动它。
func containerOwnedBy(name string, labels map[string]string, executionID string) error {
	if got := labels[executionIDLabel]; got != executionID {
		return errors.Wrap(ErrEngineCall, "containerbackend: 对账命中同名容器 "+name+
			" 但执行标识不符（got="+strconv.Quote(got)+" want="+strconv.Quote(executionID)+
			"）——拒绝，绝不动别人的容器")
	}
	return nil
}

// startedAt 引擎的 StartedAt 字段 → 「曾被启动过」。
//
// 引擎契约：从未启动的容器 StartedAt 是零值时间（0001-01-01T00:00:00Z）。
// 判据：非零值即启动过——「建了没启动」与「跑完了」的分界（接管方据此
// 决定要不要替它启动；issue #121）。
func startedAt(v string) bool {
	return v != "" && !strings.HasPrefix(v, "0001-01-01")
}

// errContainerNameConflict 创建时容器名已被占（引擎 409）：对账与创建之间的
// 竞态窗口（并发创建者先到了），不是「创建失败」。
var errContainerNameConflict = errors.New("containerbackend: 容器名已被占（并发创建者先到）")

// mergeDetail 把幂等事实并进既有明细（不覆盖既有键）：执行标识 + 是否走了
// 对账路径。与 K8s 一步式同一张表（宿主按键读，不按实现猜）。
func mergeDetail(base map[string]any, executionID string, reconciled bool) map[string]any {
	if executionID == "" {
		return base
	}
	if base == nil {
		base = map[string]any{}
	}
	if _, exists := base["execution_id"]; !exists {
		base["execution_id"] = executionID
	}
	if reconciled {
		if _, exists := base["reconciled"]; !exists {
			base["reconciled"] = true
		}
	}
	return base
}
