package cluster

// quota_tenant_test.go —— 租户维度配额与公平消费的判据（runtime#179）。
//
// 对照 issue §4：
//   - 两租户并发投递：各自不超过声明的租户上限，超限任务被拒且原因可判；
//   - 全局池不足时任务归还、不超卖；两级判据顺序确定（先全局后租户）；
//   - 公平序列：低频租户在争抢下欠账追平（确定性序列断言）；
//   - 不声明租户时既有单租户配额行为零回归（行为逐字不变）。

import (
	"context"
	"sync"
	"testing"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/scheduling"
	"github.com/yi-nology/goagent-kernel/taskboard"
)

// memQuotaStore 测试用配额替身：按 Resource 分账的全局上限表。
// 判据形态对齐 kernel 契约：原子（锁内）、整单占用、超释放拒（ErrOverRelease）。
type memQuotaStore struct {
	mu     sync.Mutex
	limits map[string]int64
	used   map[string]int64
	seq    int
}

func newMemQuota(limits map[string]int64) *memQuotaStore {
	return &memQuotaStore{limits: limits, used: map[string]int64{}}
}

func (q *memQuotaStore) Reserve(_ context.Context, resource string, n int64) (scheduling.QuotaLease, error) {
	return q.ReserveLease(context.Background(), scheduling.QuotaRequest{Resource: resource, Amount: n})
}

func (q *memQuotaStore) ReserveLease(_ context.Context, req scheduling.QuotaRequest) (scheduling.QuotaLease, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	limit := q.limits[req.Resource] // 未登记资源按 0 处理（fail-closed）
	if q.used[req.Resource]+req.Amount > limit {
		return scheduling.QuotaLease{}, scheduling.ErrQuotaExhausted
	}
	q.used[req.Resource] += req.Amount
	q.seq++
	return scheduling.QuotaLease{
		Resource: req.Resource, Amount: req.Amount,
		Token: "tok-" + req.Resource + "-" + string(rune('a'+q.seq)),
	}, nil
}

func (q *memQuotaStore) Release(_ context.Context, lease scheduling.QuotaLease) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.used[lease.Resource] < lease.Amount {
		return scheduling.ErrOverRelease
	}
	q.used[lease.Resource] -= lease.Amount
	return nil
}

func (q *memQuotaStore) Reclaim(_ context.Context, lease scheduling.QuotaLease) error {
	return q.Release(context.Background(), lease)
}

func (q *memQuotaStore) SweepExpired(_ context.Context) (int, error) { return 0, nil }

func (q *memQuotaStore) usage(resource string) int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used[resource]
}

func TestQuotaRejectReasonVocab(t *testing.T) {
	if !QuotaRejectGlobal.Valid() || !QuotaRejectTenant.Valid() {
		t.Fatal("词表内取值应判 valid")
	}
	if QuotaRejectReason("other").Valid() {
		t.Fatal("词表外取值应判 invalid（封闭词表）")
	}
	if got := TenantQuotaResource("t1", "gpu"); got != "tenant:t1:gpu" {
		t.Fatalf("租户池键形不对: %q", got)
	}
}

// TestTwoLevelQuotaTenantLimited 两租户各自限额：租户 A 占满自己的池后，
// A 的新任务被租户池拒（原因可判），B 不受影响；全局池余量保持。
func TestTwoLevelQuotaTenantLimited(t *testing.T) {
	quota := newMemQuota(map[string]int64{
		"gpu":            10, // 全局池
		"tenant:A:gpu":   1,  // 租户 A 限 1
		"tenant:B:gpu":   10, // 租户 B 限 10
	})
	env := &execEnv{
		quota: quota, quotaResource: "gpu", quotaAmount: 1,
		tenantQuotaLimit: func(tenant string) int64 {
			switch tenant {
			case "A":
				return 1
			case "B":
				return 10
			}
			return 0
		},
	}
	ctx := context.Background()
	taskOf := func(id, tenant string) taskboard.Task {
		return taskboard.Task{ID: taskboard.TaskID(id), Tenant: tenant}
	}

	// A 的第一单：两级都过。
	rel, reject, err := env.reserveQuotaTwoLevel(ctx, taskOf("a1", "A"))
	if err != nil || reject != "" || rel == nil {
		t.Fatalf("A 首单应成功: hasRelease=%v reject=%q err=%v", rel != nil, reject, err)
	}
	// A 的第二单：全局够、租户满 ⇒ 租户池拒（原因可判），全局不留半单。
	rel2, reject2, err2 := env.reserveQuotaTwoLevel(ctx, taskOf("a2", "A"))
	if err2 != nil || reject2 != QuotaRejectTenant || rel2 != nil {
		t.Fatalf("A 超限应被租户池拒: hasRelease=%v reject=%q err=%v", rel2 != nil, reject2, err2)
	}
	if u := quota.usage("gpu"); u != 1 {
		t.Fatalf("整单归还后全局池应回到 1: %d", u)
	}
	// B 不受 A 影响。
	relB, rejectB, errB := env.reserveQuotaTwoLevel(ctx, taskOf("b1", "B"))
	if errB != nil || rejectB != "" {
		t.Fatalf("B 应不受 A 限流影响: reject=%q err=%v", rejectB, errB)
	}
	relB()
	rel()
	if u := quota.usage("gpu"); u != 0 {
		t.Fatalf("释放后全局池应清零: %d", u)
	}
}

// TestTwoLevelQuotaGlobalFirst 全局池先判：全局不足时连租户判定都不进
//（顺序确定）；租户池键形按声明落账。
func TestTwoLevelQuotaGlobalFirst(t *testing.T) {
	quota := newMemQuota(map[string]int64{"gpu": 1, "tenant:A:gpu": 10})
	env := &execEnv{
		quota: quota, quotaResource: "gpu", quotaAmount: 1,
		tenantQuotaLimit: func(string) int64 { return 10 },
	}
	ctx := context.Background()

	rel, reject, err := env.reserveQuotaTwoLevel(ctx, taskboard.Task{ID: "g1", Tenant: "A"})
	if err != nil || reject != "" || rel == nil {
		t.Fatalf("首单应成功: hasRelease=%v reject=%q err=%v", rel != nil, reject, err)
	}
	// 全局满：拒绝原因 = 全局不足（不是租户不足——两级判据顺序确定）。
	rel2, reject2, err2 := env.reserveQuotaTwoLevel(ctx, taskboard.Task{ID: "g2", Tenant: "A"})
	if err2 != nil || reject2 != QuotaRejectGlobal || rel2 != nil {
		t.Fatalf("全局不足应先判且原因可判: reject=%q err=%v", reject2, err2)
	}
	rel()
}

// TestTwoLevelQuotaNoTenantUnchanged 无租户声明（默认命名空间）零回归：
// 只走全局池，行为与单租户配额逐字一致。
func TestTwoLevelQuotaNoTenantUnchanged(t *testing.T) {
	quota := newMemQuota(map[string]int64{"gpu": 1})
	env := &execEnv{
		quota: quota, quotaResource: "gpu", quotaAmount: 1,
		tenantQuotaLimit: func(string) int64 { return 5 },
	}
	ctx := context.Background()
	rel, reject, err := env.reserveQuotaTwoLevel(ctx, taskboard.Task{ID: "plain"})
	if err != nil || reject != "" || rel == nil {
		t.Fatalf("无租户声明应只走全局: hasRelease=%v reject=%q err=%v", rel != nil, reject, err)
	}
	rel2, reject2, err2 := env.reserveQuotaTwoLevel(ctx, taskboard.Task{ID: "plain-2"})
	if err2 != nil || reject2 != QuotaRejectGlobal || rel2 != nil {
		t.Fatalf("全局不足的拒绝原因应可判: reject=%q err=%v", reject2, err2)
	}
	rel()
}

// TestTwoLevelQuotaInfraError 配额存储故障不是拒绝：错误上抛（重试也没用
// 的那类），任务由调用方归还。
func TestTwoLevelQuotaInfraError(t *testing.T) {
	env := &execEnv{
		quota: boomQuota{}, quotaResource: "gpu", quotaAmount: 1,
		tenantQuotaLimit: func(string) int64 { return 1 },
	}
	rel, reject, err := env.reserveQuotaTwoLevel(context.Background(), taskboard.Task{ID: "x", Tenant: "A"})
	if err == nil || rel != nil || reject != "" {
		t.Fatalf("基础设施故障应上抛错误（不是拒绝）: hasRelease=%v reject=%q err=%v", rel != nil, reject, err)
	}
}

type boomQuota struct{}

func (boomQuota) Reserve(context.Context, string, int64) (scheduling.QuotaLease, error) {
	return scheduling.QuotaLease{}, errors.New("simulated store outage")
}
func (boomQuota) ReserveLease(context.Context, scheduling.QuotaRequest) (scheduling.QuotaLease, error) {
	return scheduling.QuotaLease{}, errors.New("simulated store outage")
}
func (boomQuota) Release(context.Context, scheduling.QuotaLease) error {
	return errors.New("simulated store outage")
}
func (boomQuota) Reclaim(context.Context, scheduling.QuotaLease) error {
	return errors.New("simulated store outage")
}
func (boomQuota) SweepExpired(context.Context) (int, error) { return 0, nil }

// TestTenantFairOrder 租户公平消费序（确定性序列）：A 已被服务 3 次、B 零次，
// 同批候选按欠账排序 ⇒ B 先出；欠账追平后按认领序。
func TestTenantFairOrder(t *testing.T) {
	env := &execEnv{tenantFair: true, tenantServed: map[string]uint64{"A": 3}}
	batch := []taskboard.Task{
		{ID: "a-4", Tenant: "A"},
		{ID: "b-1", Tenant: "B"},
		{ID: "a-5", Tenant: "A"},
		{ID: "b-2", Tenant: "B"},
		{ID: "plain-1"}, // 空租户：不参与公平键
	}
	got := env.orderTenantFair(batch)
	// B（欠账 0）先于 A（欠账 3）；各自批内保持认领序；空租户保持原相对序。
	wantIDs := []taskboard.TaskID{"b-1", "b-2", "a-4", "a-5", "plain-1"}
	for i, id := range wantIDs {
		if got[i].ID != id {
			t.Fatalf("公平序不对: got=%v", ids(got))
		}
	}
	// 消费记账推进欠账（确定性序列断言）：B 记 2 次后 B=2 < A=3 ⇒ B 仍先出。
	env.recordTenantServed("B")
	env.recordTenantServed("B")
	batch2 := []taskboard.Task{{ID: "a-6", Tenant: "A"}, {ID: "b-3", Tenant: "B"}}
	got2 := env.orderTenantFair(batch2)
	if got2[0].ID != "b-3" {
		t.Fatalf("欠账少的租户应先出（B=2 < A=3）: got=%v", ids(got2))
	}
	// B 再记 2 次：B=4 > A=3 ⇒ A 的欠账更深，A 反超先出（欠账追平方向可判）。
	env.recordTenantServed("B")
	env.recordTenantServed("B")
	batch3 := []taskboard.Task{{ID: "a-7", Tenant: "A"}, {ID: "b-4", Tenant: "B"}}
	got3 := env.orderTenantFair(batch3)
	if got3[0].ID != "a-7" {
		t.Fatalf("欠账反超后 A 应先出（B=4 > A=3）: got=%v", ids(got3))
	}
}

func ids(ts []taskboard.Task) []taskboard.TaskID {
	out := make([]taskboard.TaskID, len(ts))
	for i, t := range ts {
		out[i] = t.ID
	}
	return out
}

// TestTenantFairDisabled 默认关：不排序（认领序原样）。
func TestTenantFairDisabled(t *testing.T) {
	env := &execEnv{tenantServed: map[string]uint64{}}
	batch := []taskboard.Task{{ID: "a", Tenant: "A"}, {ID: "b", Tenant: "B"}}
	got := env.orderTenantFair(batch)
	if got[0].ID != "a" || got[1].ID != "b" {
		t.Fatalf("TenantFair 关闭时应保持认领序: %v", ids(got))
	}
}
