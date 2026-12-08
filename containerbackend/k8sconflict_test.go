// k8sconflict_test.go —— issue #132：409 冲突落点必须复核 execution-id 标签。
//
// 判据先于实现：409 只说明「同名对象已存在」，没说「它是本执行标识的」。
// 同名的非本 executions 家族对象（别的控制器建的、标签缺失的历史对象）
// 落在这条路径上时，绝不能对着它等终态，更不能按 UID 前置条件删它——
// UID 就是它的 ⇒ 前置条件拦不住。判据与对账闸（k8sReconcileJob /
// reconcileSessionPod）同一口径：标签不符 ⇒ 拒绝（fail-closed）。
//
// 反向验证：去掉 409 落点的标签复核 ⇒ 用例转红（对着别人的对象等终态，
// 收场时还按 UID 把它删了）。
package containerbackend

import (
	"context"
	"net/http"
	"strings"
	"testing"

	kerrors "github.com/oekit/pkg/errors"
)

// TestK8sExecConflictForeignObjectRefused 一步式：409 命中同名但**不是**
// 本执行标识的作业 ⇒ 拒绝（不对着它等终态、不删它）。
func TestK8sExecConflictForeignObjectRefused(t *testing.T) {
	f := &fakeKube{
		jobCreateStatus: 409,
		// 同名对象不带执行标识标签（历史对象 / 别的控制器建的）。
		jobConflictLabels: map[string]string{},
	}
	k := newFakeK8sJob(t, f)
	_, err := k.Exec(context.Background(), execWithID())
	if err == nil {
		t.Fatal("409 命中非本执行标识的作业必须拒绝（fail-closed），不得对着它等终态")
	}
	if !kerrors.Is(err, ErrAPICall) {
		t.Fatalf("期望基础设施故障（fail-closed 拒绝），得到 %v", err)
	}
	if !strings.Contains(err.Error(), "执行标识不符") {
		t.Fatalf("错误文案必须点明归属不符：%v", err)
	}
	snap := f.snapshot()
	if len(snap.jobDeletes) != 0 {
		t.Fatalf("绝不许删除别人的作业（UID 前置条件拦不住——UID 就是它的）：%v", snap.jobDeletes)
	}
	if snap.getCalls > 1 {
		t.Fatalf("复核之外不得再轮询（不得对着别人的对象等终态）：getCalls=%d", snap.getCalls)
	}
	if len(snap.jobRaw) != 1 {
		t.Fatalf("只允许一次创建请求：%d", len(snap.jobRaw))
	}
}

// TestK8sSessionConflictForeignPodRefused 会话面：409 命中同名但**不是**
// 本执行标识的 Pod ⇒ 拒绝（绝不对着它建会话、更不能删它）。
func TestK8sSessionConflictForeignPodRefused(t *testing.T) {
	f := &fakeKube{
		podCreateStatus: http.StatusConflict,
		// 同名 Pod 不带执行标识标签（历史对象 / 别的控制器建的）。
		podConflictLabels: map[string]string{},
	}
	k := newFakeK8sSession(t, f)
	_, err := k.Create(context.Background(), runSessionCreate("run-sess-1"))
	if err == nil {
		t.Fatal("409 命中非本执行标识的 Pod 必须拒绝，绝不对着它建会话")
	}
	if !kerrors.Is(err, ErrAPICall) {
		t.Fatalf("期望基础设施故障（fail-closed 拒绝），得到 %v", err)
	}
	if !strings.Contains(err.Error(), "执行标识不符") {
		t.Fatalf("错误文案必须点明归属不符：%v", err)
	}
	snap := f.sessSnapshot()
	if len(snap.podDeletes) != 0 {
		t.Fatalf("绝不许删除别人的 Pod：%v", snap.podDeletes)
	}
	// 本次创建的禁网策略必须回收（fail-closed 收场不留孤儿策略）。
	if len(f.snapshot().npDeletes) != 1 {
		t.Fatalf("本次创建的策略必须回收：%v", f.snapshot().npDeletes)
	}
}
