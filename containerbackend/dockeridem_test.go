// dockeridem_test.go —— issue #121：一步式作业的执行幂等（ExecutionID）。
//
// 判据先于实现：kernel backend.Job.ExecutionID 的幂等契约（后端用它派生稳定
// 资源名并在创建前对账……不会产生第二份作业）在 Docker 一步式缺席——本文件
// 是它的机判面（与 k8sjobidem_test.go 同一放置纪律）。
//
// 四条验收的机判位置：
//  1. 「创建应答丢失」后重试 ⇒ 引擎里只有一份容器 → TestDockerExecResponseLostRetry
//  2. 重试返回既有作业的结果（不重跑） → 同上
//  3. 对账先于创建：已存在时不发创建请求 → TestDockerExecReconcileBeforeCreate
//  4. 反向验证：去掉 ExecutionID 绑定 ⇒ 用例必须红 → TestDockerExecExecutionIDStableName
//     （绑定去掉后，重试按随机名对账必然 404 ⇒ 二次创建 ⇒ 创建请求数=2 ⇒ 红）
package containerbackend

import (
	"context"
	"strings"
	"testing"

	kerrors "github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/backend"
)

const testDockerExecID = "run-42-a1B2c3"

// dockerJobWithID 带执行标识的一步式作业声明。
func dockerJobWithID() backend.Job {
	return backend.Job{
		Image:       "registry.example/app@sha256:deadbeef",
		ExecutionID: testDockerExecID,
	}
}

// TestDockerExecExecutionIDStableName 验收标准 4（反向验证的载体）：同一执行
// 标识必须派生出同一个容器名（幂等键的绑定点）；空标识走非幂等路径。
func TestDockerExecExecutionIDStableName(t *testing.T) {
	a := oneShotContainerName(testDockerExecID)
	if a != oneShotContainerName(testDockerExecID) {
		t.Fatal("同一执行标识必须派生出同一容器名（幂等键的前提）")
	}
	if oneShotContainerName("run-43") == a {
		t.Fatal("不同执行标识不得派生同名容器")
	}
	if !strings.HasPrefix(a, "gak-job-") {
		t.Fatalf("派生名必须带一步式语义前缀（与 K8s 一步式同一张派生表）：%s", a)
	}
	if strings.HasPrefix(oneShotContainerName(""), "gak-job-") {
		t.Fatal("空执行标识必须走非幂等路径（随机名，不落稳定派生名）")
	}
}

// TestDockerExecReconcileBeforeCreate 验收标准 3：对账查询先于创建——
// 同标识容器已存在 ⇒ 不发出创建请求，返回既有作业的结果。
func TestDockerExecReconcileBeforeCreate(t *testing.T) {
	f := &fakeEngine{exitCode: 0}
	f.logsRaw = frame(1, "from-existing-job\n")
	d := newFake(t, f)
	f.seedContainer(oneShotContainerName(testDockerExecID), testDockerExecID)

	res, err := d.Exec(context.Background(), dockerJobWithID())
	if err != nil {
		t.Fatal(err)
	}
	if !res.OK || res.Stdout != "from-existing-job\n" {
		t.Fatalf("必须返回既有作业的结果：res=%+v", res)
	}
	if len(f.createReqs) != 0 {
		t.Fatalf("已存在时不得发出创建请求：%d", len(f.createReqs))
	}
	detail, _ := res.Detail.(map[string]any)
	if detail["execution_id"] != testDockerExecID || detail["reconciled"] != true {
		t.Fatalf("对账事实未进明细：%+v", detail)
	}
	if f.removed != 1 {
		t.Fatalf("对账命中方负责收尾清理：removed=%d", f.removed)
	}
}

// TestDockerExecResponseLostRetry 验收标准 1+2：「容器已创建但创建应答丢失」
// 后重试 ⇒ 引擎里只有一份容器（不得出现第二份作业），且重试返回既有作业的
// 结果（而不是新建并重跑）。
func TestDockerExecResponseLostRetry(t *testing.T) {
	f := &fakeEngine{createLost: true, exitCode: 0}
	f.logsRaw = frame(1, "out\n")
	d := newFake(t, f)

	// 第一次：POST 落容器后回 504（应答丢失）⇒ 作业视角是基础设施故障。
	_, err := d.Exec(context.Background(), dockerJobWithID())
	if !kerrors.Is(err, ErrEngineCall) {
		t.Fatalf("创建应答丢失必须以基础设施故障呈现：%v", err)
	}
	if len(f.createReqs) != 1 {
		t.Fatalf("首次创建必须只发一次请求：%d", len(f.createReqs))
	}
	if f.live() != 1 {
		t.Fatalf("容器真的建出来了（只是应答丢了）：live=%d", f.live())
	}
	if f.removed != 0 {
		t.Fatalf("创建结果不明时不得删容器（可能已被并发重试接管）：removed=%d", f.removed)
	}

	// 重试（同一执行标识）：对账命中既有容器 ⇒ 不再创建，接管它取结果。
	res, err := d.Exec(context.Background(), dockerJobWithID())
	if err != nil {
		t.Fatalf("重试必须接管既有容器：%v", err)
	}
	if !res.OK || res.Stdout != "out\n" {
		t.Fatalf("重试必须返回既有作业的结果（而不是重跑）：res=%+v", res)
	}
	detail, _ := res.Detail.(map[string]any)
	if detail["reconciled"] != true {
		t.Fatalf("重试必须走对账路径：%+v", detail)
	}
	if len(f.createReqs) != 1 {
		t.Fatalf("重试后引擎里只允许一份容器（创建请求总共一次）：%d", len(f.createReqs))
	}
	if f.live() != 0 {
		t.Fatalf("收场后容器必须被清理：live=%d", f.live())
	}
}

// TestDockerExecConcurrentCreateRace 对账与创建之间的竞态窗口：并发创建者
// 先到 ⇒ 创建回 409 ⇒ 补一次对账后接管它（不产生第二份作业）。
func TestDockerExecConcurrentCreateRace(t *testing.T) {
	f := &fakeEngine{createRace: true, exitCode: 0}
	f.logsRaw = frame(1, "out\n")
	d := newFake(t, f)
	res, err := d.Exec(context.Background(), dockerJobWithID())
	if err != nil {
		t.Fatalf("409 在幂等路径上是对账命中，不是故障：%v", err)
	}
	if !res.OK || res.Stdout != "out\n" {
		t.Fatalf("必须返回既有作业的结果：res=%+v", res)
	}
	detail, _ := res.Detail.(map[string]any)
	if detail["reconciled"] != true {
		t.Fatalf("409 必须按对账命中处理：%+v", detail)
	}
	if len(f.createReqs) != 1 {
		t.Fatalf("409 路径不得重发创建请求：%d", len(f.createReqs))
	}
}
// TestDockerExecExecutionIDLabelBinding 容器名与 execution-id 标签都绑定
// 执行标识（标签是对账的认人点）。
func TestDockerExecExecutionIDLabelBinding(t *testing.T) {
	f := &fakeEngine{}
	d := newFake(t, f)
	if _, err := d.Exec(context.Background(), dockerJobWithID()); err != nil {
		t.Fatal(err)
	}
	if len(f.createReqs) != 1 {
		t.Fatalf("创建请求数：%d", len(f.createReqs))
	}
	if got := f.createReqs[0].Labels[executionIDLabel]; got != testDockerExecID {
		t.Fatalf("容器标签缺执行标识：%+v", f.createReqs[0].Labels)
	}
	if f.createNames[0] != oneShotContainerName(testDockerExecID) {
		t.Fatalf("容器名未绑定执行标识：%s", f.createNames[0])
	}
}

// TestDockerExecForeignContainerRefused 对账命中同名容器但执行标识不符：
// 可能是宿主自己的同名容器（散列碰撞 / 名字抢占）⇒ 拒绝，绝不动它。
func TestDockerExecForeignContainerRefused(t *testing.T) {
	f := &fakeEngine{}
	d := newFake(t, f)
	f.seedContainer(oneShotContainerName(testDockerExecID), "someone-elses-run")

	_, err := d.Exec(context.Background(), dockerJobWithID())
	if !kerrors.Is(err, ErrEngineCall) {
		t.Fatalf("标识不符必须拒绝（fail-closed）：%v", err)
	}
	if len(f.createReqs) != 0 {
		t.Fatal("标识不符时不得创建任何容器")
	}
	if f.removed != 0 {
		t.Fatalf("别人的容器不许动：removed=%d", f.removed)
	}
}

// TestDockerExecWithoutExecutionID 非幂等路径（空 ExecutionID）保持现状：
// 随机名、无标签、无对账。
func TestDockerExecWithoutExecutionID(t *testing.T) {
	f := &fakeEngine{}
	d := newFake(t, f)
	if _, err := d.Exec(context.Background(), backend.Job{Image: "img"}); err != nil {
		t.Fatal(err)
	}
	if len(f.createReqs) != 1 {
		t.Fatalf("创建请求数：%d", len(f.createReqs))
	}
	if len(f.createReqs[0].Labels) != 0 {
		t.Fatalf("非幂等路径不得打执行标识标签：%+v", f.createReqs[0].Labels)
	}
	if strings.HasPrefix(f.createNames[0], "gak-job-") {
		t.Fatalf("非幂等路径不得用稳定派生名：%s", f.createNames[0])
	}
}
