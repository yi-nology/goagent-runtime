// k8sjobsessionpod.go —— 会话驻留 Pod 的载荷与传输：v1 Pod 装配、对账、
// 创建落点分级、就绪等待与按 UID 删除（issue #66）。
//
// 拆分只为满足单文件 400 行阈值：语义（Create/Exec/Destroy 的步骤契约）在
// k8sjobsession.go，exec 子资源的 websocket 通道在 k8sjobsessionexec.go。
// 安全约束与容器装配复用 k8sjobwire.go 的同一张表（不多一份真相）。
package containerbackend

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/concurrency/retry"

	"github.com/oekit/pkg/errors"
)

// k8sPodObject 驻留会话的 Pod 载荷（spec 复用 k8sjobwire.go 的 k8sPodSpec
// ——安全约束与容器装配是同一张表，不多一份真相）。
type k8sPodObject struct {
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Metadata   k8sObjectMeta `json:"metadata"`
	Spec       k8sPodSpec    `json:"spec"`
}

// buildK8sSessionPod 会话声明 → v1 Pod 载荷。
//
// 安全约束与容器装配复用一步式作业的同一张表（k8sjobwire.go）；差异：
//   - 入口 Command = 保活形态（一步式是镜像入口 + Args）；
//   - activeDeadlineSeconds = 会话 TTL（服务端泄漏兜底；Job 用的是自己的
//     spec.activeDeadlineSeconds 做作业墙钟，两个轴不同）；
//   - restartPolicy=Never：保活容器退出 = 会话死亡，重启不延续环境状态
//     ——死亡可见比重启出一个「空环境」诚实。
func buildK8sSessionPod(name, ns string, spec SessionSpec, k *K8sJob, ttl int) k8sPodObject {
	labels := map[string]string{k8sJobLabel: name, k8sManagedByLabel: k8sManagedByValue}
	podLabels := map[string]string{k8sJobLabel: name}
	if spec.ExecutionID != "" {
		labels[executionIDLabel] = spec.ExecutionID
		podLabels[executionIDLabel] = spec.ExecutionID
	}
	env := make([]k8sEnvVar, 0, len(spec.Env))
	for _, kv := range spec.Env {
		key, value, _ := strings.Cut(kv, "=")
		env = append(env, k8sEnvVar{Name: key, Value: value})
	}
	var volumes []k8sVolume
	var mounts []k8sVolumeMount
	for i, m := range spec.Mounts {
		volName := "mnt-" + strconv.Itoa(i)
		volumes = append(volumes, k8sVolume{Name: volName, HostPath: &k8sHostPath{Path: m.Source}})
		mounts = append(mounts, k8sVolumeMount{Name: volName, MountPath: m.Target, ReadOnly: m.ReadOnly})
	}
	limits := map[string]string{}
	if spec.Budget.MaxMemory > 0 {
		limits["memory"] = strconv.FormatInt(spec.Budget.MaxMemory, 10)
	}
	var inits []k8sContainer
	if k.k8sEgressProbeRequired() {
		inits = append(inits, k8sEgressProbeContainer(k.probe))
	}
	return k8sPodObject{
		APIVersion: "v1",
		Kind:       "Pod",
		Metadata:   k8sObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Spec: k8sPodSpec{
			RestartPolicy:                "Never",
			ServiceAccountName:           k.serviceAccount,
			AutomountServiceAccountToken: false,
			SecurityContext: k8sPodSecurityContext{
				RunAsNonRoot:   true,
				SeccompProfile: &k8sSeccompProfile{Type: "RuntimeDefault"},
			},
			InitContainers:        inits,
			ActiveDeadlineSeconds: int64(ttl), // 服务端 TTL：泄漏兜底，到点 kubelet 强杀
			Containers: []k8sContainer{{
				Name:       k8sSessionContainerName,
				Image:      spec.Image, // 带 digest 的引用原样携带
				Command:    append([]string(nil), keepAliveEntrypoint...),
				Env:        env,
				WorkingDir: spec.WorkDir,
				Resources:  k8sResources{Limits: limits},
				SecurityContext: k8sContainerSecurityContext{
					AllowPrivilegeEscalation: false,
					ReadOnlyRootFilesystem:   true,
					Capabilities:             &k8sCapabilities{Drop: []string{"ALL"}},
				},
				VolumeMounts: mounts,
			}},
			Volumes: volumes,
		},
	}
}

// reconcileSessionPod 对账先于创建（会话 Pod 落法）：按派生名 GET。
//
// 返回 (found, uid, live)：
//
//   - 404 ⇒ (false, "", false)，照常创建；
//   - 活 Pod（非终态、无 deletionTimestamp）且 execution-id 标签相符 ⇒
//     (true, uid, true)，复用；
//   - 终态 / 删除中的同名 Pod 且标签相符 ⇒ 属主核验通过，按 UID 前置条件
//     清理（issue #276 同一纪律：绝不按名字误删后来者），返回 (true, uid,
//     false)，调用方照常创建；
//   - 标签不符 ⇒ 拒绝（别人的 Pod，绝不对着它建会话）；
//   - 查询失败 ⇒ 拒绝创建（fail-closed：无法确认同标识会话是否已存在）。
func (k *K8sJob) reconcileSessionPod(ctx context.Context, ns, name, executionID string) (bool, string, bool, error) {
	pod, found, err := k.getPod(ctx, ns, name)
	if err != nil {
		return false, "", false, errors.Wrap(ErrAPICall,
			"containerbackend: 会话对账查询失败，拒绝创建（无法确认同标识 Pod 是否已存在）: "+err.Error())
	}
	if !found {
		return false, "", false, nil
	}
	if pod.Metadata.Labels[executionIDLabel] != executionID {
		return false, "", false, errors.Wrap(ErrAPICall, fmt.Sprintf(
			"containerbackend: 对账命中同名 Pod %s/%s 但执行标识不符（got=%q want=%q）——拒绝创建，绝不动别人的 Pod",
			ns, name, pod.Metadata.Labels[executionIDLabel], executionID))
	}
	if !k8sSessionPodLive(pod) {
		// 终态 / 删除中：清理后重建（清理失败 ⇒ 拒绝重建，避免与控制面竞态）。
		if err := k.deletePodWithUID(ctx, ns, name, pod.Metadata.UID); err != nil {
			return false, "", false, errors.Wrap(ErrAPICall,
				"containerbackend: 对账命中垂死同名 Pod 但清理失败，拒绝重建: "+err.Error())
		}
		return true, pod.Metadata.UID, false, nil
	}
	return true, pod.Metadata.UID, true, nil
}

// k8sSessionPodLive 会话 Pod 是否活着（可被 exec）：终态（Succeeded/Failed）
// 与删除中（deletionTimestamp 已打）都算死——前者环境已终结，后者正在消失。
// Unknown phase 是节点失联的中间态：按活处理（不重复创建，比复用判断错误
// 地删掉一个可能还活着的 Pod 更安全，与 osbLiveState 的方向一致）。
func k8sSessionPodLive(p k8sPod) bool {
	if p.Metadata.DeletionTimestamp != nil {
		return false
	}
	switch p.Status.Phase {
	case "Succeeded", "Failed":
		return false
	default:
		return true
	}
}

// getPod 按名查 Pod：404 = 不存在。
func (k *K8sJob) getPod(ctx context.Context, ns, name string) (k8sPod, bool, error) {
	resp, err := k.call(ctx, http.MethodGet, k8sPodsPath(ns)+"/"+url.PathEscape(name), nil, nil)
	if err != nil {
		return k8sPod{}, false, err
	}
	if resp.status == http.StatusNotFound {
		return k8sPod{}, false, nil
	}
	if err := k8sAPIError("查询 Pod", resp); err != nil {
		return k8sPod{}, false, err
	}
	var out k8sPod
	if err := json.Unmarshal(resp.body, &out); err != nil {
		return k8sPod{}, false, errors.Wrap(ErrAPICall, "containerbackend: 解析 Pod 应答失败: "+err.Error())
	}
	return out, true, nil
}

// createSessionPod 创建驻留会话 Pod（落点分级复用 k8sjobidem 的四态）。
func (k *K8sJob) createSessionPod(ctx context.Context, ns, name string, spec SessionSpec, ttl int) (k8sCreateOutcome, string, error) {
	resp, err := k.call(ctx, http.MethodPost, k8sPodsPath(ns), buildK8sSessionPod(name, ns, spec, k, ttl), nil)
	if err != nil {
		return k8sCreateUncertain, "", err // 传输失败：请求可能已到达服务端
	}
	if resp.status >= 200 && resp.status < 300 {
		var out k8sPod
		if jerr := json.Unmarshal(resp.body, &out); jerr != nil {
			return k8sCreated, "", nil // 已建成但读不出 UID：显式清理退化到 TTL
		}
		return k8sCreated, out.Metadata.UID, nil
	}
	if resp.status == http.StatusConflict {
		return k8sCreateConflict, "", k8sAPIError("创建 Pod", resp)
	}
	if resp.status >= 500 {
		return k8sCreateUncertain, "", k8sAPIError("创建 Pod", resp) // 5xx：可能已受理
	}
	return k8sCreateRejected, "", k8sAPIError("创建 Pod", resp)
}

// waitSessionPodReady 等 Pod 进入 Running（exec 子资源只对 Running 的 Pod
// 有意义）。终态 / 删除中 = 创建已失败；等待上限 WithK8sSessionReadyWait
// （镜像拉取慢的集群放大它）；ctx 取消随取消上抛。
func (k *K8sJob) waitSessionPodReady(ctx context.Context, ns, name string) error {
	// 轮询节拍与超时/取消交由 oekit/concurrency/retry.Poll 承接（零 timer 泄漏）。
	// 「未就绪即终结」是**结论已定**（不是「再等等」）⇒ 终止轮询并把结论带出去。
	var fatal error
	err := retry.Poll(ctx, k.pollInterval, k.sessionReadyWaitFor(), func() (bool, error) {
		pod, found, err := k.getPod(ctx, ns, name)
		if err == nil && found {
			if pod.Status.Phase == "Running" {
				return true, nil
			}
			if !k8sSessionPodLive(pod) {
				fatal = errors.New("containerbackend: 会话 Pod 未就绪即终结（phase=" + pod.Status.Phase +
					"）——镜像起不来或被约束拒绝（runAsNonRoot / 只读 rootfs / TTL），重建会话前先修环境")
				return true, nil
			}
		}
		return false, nil
	})
	if fatal != nil {
		return fatal
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, retry.ErrTimeout) {
		return errors.Wrap(ErrAPICall,
			"containerbackend: 会话 Pod 就绪等待超时（Pod 未在期限内进入 Running）")
	}
	return errors.Wrap(ErrAPICall, "containerbackend: 等待会话 Pod 就绪被取消: "+err.Error())
}

// sessionReadyWaitFor 就绪等待上限（0 = 缺省 60s）。
func (k *K8sJob) sessionReadyWaitFor() time.Duration {
	if k.sessionReadyWait <= 0 {
		return 60 * time.Second
	}
	return k.sessionReadyWait
}

// deletePodWithUID 按 UID 前置条件删除会话 Pod（与 deleteJobWithUID 同一
// 纪律：UID 不符 ⇒ API 拒绝（409）且**不删**——绝不按名字误删后来者；
// 404 = 已被 TTL/控制面清掉，清理幂等）。
func (k *K8sJob) deletePodWithUID(ctx context.Context, ns, name, uid string) error {
	if uid == "" {
		return nil // UID 未知：宁可交给 TTL 兜底，也不冒误删风险（与 Job 同判）
	}
	body := k8sDeleteOptions{
		PropagationPolicy: "Background",
		Preconditions:     &k8sDeletePreconditions{UID: uid},
	}
	resp, err := k.call(ctx, http.MethodDelete, k8sPodsPath(ns)+"/"+url.PathEscape(name), body, nil)
	if err != nil {
		return err
	}
	switch resp.status {
	case http.StatusNotFound:
		return nil // 已被 TTL / 控制面清掉：清理是幂等的
	case http.StatusConflict:
		return nil // UID 不符：同名对象是后来者，拒绝删除即正确结果
	}
	return k8sAPIError("删除 Pod", resp)
}

// cleanupPodWithUID 脱离调用方取消的短超时清理（清理失败不掩盖主结果）。
func (k *K8sJob) cleanupPodWithUID(ctx context.Context, ns, name, uid string) {
	cctx, cancel := async.DetachedWithTimeout(ctx, 10*time.Second)
	defer cancel()
	_ = k.deletePodWithUID(cctx, ns, name, uid)
}
