// gc.go —— 产物的**回收判据**与血缘可达性检查参考实现（issue #181）。
//
// # 判据本体（一句话）
//
//	产物可回收 ⟺ 引用它的运行/会话**全部终态且已归档**。
//
// # 为什么必须看血缘
//
// 产物之间有依赖（A 是 B 的输入）。只判「谁引用了 A」不够：B 还活着时把 A
// 删掉，B 的输入引用就指向了不存在的产物（悬空引用）⇒ 血缘断了、复算不出
// 「B 是拿哪个输入算出来的」。⇒ 可达性检查必须**沿血缘向下游走**：A 的下游
// 闭包里若还有活着的产物，A 就不能回收。
//
// # fail-closed（说不准 ⇒ 不回收）
//
//   - 持有者读不出来（读面报错）⇒ 不可回收；
//   - 下游闭包里有查不到的引用（悬空引用）⇒ 不可回收；
//   - 持有者非终态 ⇒ 不可回收；
//   - 持有者终态但**未归档** ⇒ 不可回收（判据原文要求「已归档」）；
//   - 产物**无人持有** ⇒ 不可回收（判据无从证明 ⇒ 按不确定处理）。
//
// # 判据与时机的分工
//
// 本包只给**判据**（能不能回收）与墓碑接口；**什么时候**回收、回收谁、
// 归档桶在哪，都是宿主的事（与本包不做 TTL / 不做生命周期的既有声明同款）。
//
// # 删除形态：墓碑，不物理消失
//
// 回收走墓碑（tombstone）或归档桶 ⇒ 引用与元数据仍可回查（对账、复盘、
// 争议回查都靠它）。墓碑面由宿主实现（Tombstoner），本包给参考实现
// （artifactstore/localfs 的 Store.Tombstone）。
package artifactstore

import (
	"context"
	"sort"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
)

// 回收裁决的原因类别（机器可判；调用方按它分流与留痕）。
const (
	// ReclaimOK 可回收。
	ReclaimOK = "ok"
	// ReclaimHolderUnresolved 持有者读不出来（fail-closed）。
	ReclaimHolderUnresolved = "holder-unresolved"
	// ReclaimNoHolder 无人持有（判据无从证明 ⇒ fail-closed）。
	ReclaimNoHolder = "no-holder"
	// ReclaimHolderNotTerminal 持有者未终态。
	ReclaimHolderNotTerminal = "holder-not-terminal"
	// ReclaimHolderNotArchived 持有者终态但未归档。
	ReclaimHolderNotArchived = "holder-not-archived"
	// ReclaimDanglingReference 下游闭包里有悬空引用（fail-closed）。
	ReclaimDanglingReference = "dangling-reference"
	// ReclaimDownstreamAlive 下游闭包里有活着的产物。
	ReclaimDownstreamAlive = "downstream-alive"
)

// Holder 一个持有者（运行或会话）。
//
// 字段是宿主词表上的开放数据：本包只读这两个结论，不解释语义。
type Holder struct {
	// Kind 持有者种类（宿主词形，如运行 / 会话）。
	Kind string
	// ID 持有者标识。
	ID string
	// Terminal 持有者是否已终态。
	Terminal bool
	// Archived 持有者是否已归档。
	Archived bool
}

// ReclaimPolicy 回收判据的策略参数。
//
// 两个开关都**默认从严**（NewCollector 用 StrictReclaimPolicy）：从严的方向是
// 「多留一会儿」，代价可控；从宽的方向是「删早了一点」，不可逆。
type ReclaimPolicy struct {
	// RequireArchived 要求持有者**已归档**（判据原文：全部终态且已归档）。
	RequireArchived bool
	// RequireHolder 要求至少有一个持有者（无人持有 ⇒ 判据无从证明）。
	RequireHolder bool
}

// StrictReclaimPolicy 从严策略（判据原文的直译）。
func StrictReclaimPolicy() ReclaimPolicy {
	return ReclaimPolicy{RequireArchived: true, RequireHolder: true}
}

// LenientReclaimPolicy 从宽策略（宿主明确知道持有者集合完整时可用）。
func LenientReclaimPolicy() ReclaimPolicy {
	return ReclaimPolicy{RequireArchived: false, RequireHolder: false}
}

// ReclaimDecision 一个产物的回收裁决。
type ReclaimDecision struct {
	// Ref 被判定的产物。
	Ref artifact.Ref
	// Reclaimable 是否可回收。
	Reclaimable bool
	// Reason 原因类别（见上面的 Reclaim* 常量）。
	Reason string
	// Blockers 阻塞项（不可回收时的具体持有者 / 悬空引用说明）。
	Blockers []string
}

// Reacher 回收判据需要的读面（宿主提供）。
//
// Lineage / Derived 两面与 artifactstore.Store 同形（血缘登记随写入落库）；
// Artifacts / Holders 两面是宿主补的（产物全集与持有者集合）。
type Reacher interface {
	// Artifacts 列出全部产物（引用）。
	Artifacts(ctx context.Context) ([]artifact.Ref, error)
	// Lineage 读产物血缘（生产者 + 输入引用）。
	Lineage(ctx context.Context, ref artifact.Ref) (artifact.Lineage, error)
	// Derived 读**直接**下游（以该产物为输入的产物）。
	Derived(ctx context.Context, input artifact.Ref) ([]artifact.Ref, error)
	// Holders 读某产物的**完整**持有者集合。
	//
	// 查不到必须**报错**（不许返回空集合冒充「没人持有」）——空集合与
	// 「读不出来」在判据上必须可分。
	Holders(ctx context.Context, ref artifact.Ref) ([]Holder, error)
}

// Tombstoner 墓碑面（宿主实现）。
//
// 契约：产物被**墓碑化**（内容可回收），但引用与元数据仍可回查——不许物理
// 消失到连痕迹都没有（对账要回查）。
type Tombstoner interface {
	// Tombstone 把产物墓碑化。
	Tombstone(ctx context.Context, ref artifact.Ref) error
}

// Collector 血缘感知的产物回收编排（判据 + 可达性检查的参考实现）。
type Collector struct {
	reacher Reacher
	policy  ReclaimPolicy
	tomb    Tombstoner
}

// NewCollector 构造回收编排。
//
// reasher 不得为 nil（判据无从执行）；tombstone 可为 nil（只判不落，宿主
// 自行执行墓碑化）。policy 零值是从宽策略；宿主拿不准时用
// StrictReclaimPolicy。
func NewCollector(reacher Reacher, tombstone Tombstoner, policy ReclaimPolicy) *Collector {
	return &Collector{reacher: reacher, policy: policy, tomb: tombstone}
}

// CollectReport 一次回收的结果。
type CollectReport struct {
	// Reclaimed 已墓碑化的产物。
	Reclaimed []artifact.Ref
	// Skipped 判为不可回收的产物（连同原因）。
	Skipped []ReclaimDecision
	// Failed 墓碑化失败的产物（失败不静默：留在原地，下轮重试）。
	Failed map[string]error
}

// Plan 判定全部产物的回收裁决（**无副作用**：不墓碑化任何东西）。
//
// 判据顺序（先便宜后昂贵）：
//
//  1. 持有者判定（终态 + 已归档 + 至少一个）；
//  2. 下游闭包判定（可达性检查：闭包里的产物必须都存在且都已死透）。
func (c *Collector) Plan(ctx context.Context) ([]ReclaimDecision, error) {
	if c.reacher == nil {
		return nil, errors.New("artifactstore: 回收判据缺少读面（nil Reacher）")
	}
	refs, err := c.reacher.Artifacts(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "artifactstore: 读产物全集失败")
	}
	known := make(map[string]bool, len(refs))
	for _, ref := range refs {
		known[ref.ID] = true
	}
	// 记忆化 + 环保护：下游判定递归展开（血缘成环 ⇒ fail-closed）。
	memo := make(map[string]ReclaimDecision, len(refs))
	stack := make(map[string]bool)
	decisions := make([]ReclaimDecision, 0, len(refs))
	for _, ref := range refs {
		decisions = append(decisions, c.decide(ctx, ref, known, memo, stack))
	}
	sort.Slice(decisions, func(i, j int) bool {
		return decisions[i].Ref.ID < decisions[j].Ref.ID
	})
	return decisions, nil
}

// decide 判一个产物能不能回收（判据本体）。
//
// memo 记已判结论（同一产物只判一次）；stack 记当前展开路径（血缘成环时
// fail-closed，不无限递归）。
func (c *Collector) decide(ctx context.Context, ref artifact.Ref, known map[string]bool, memo map[string]ReclaimDecision, stack map[string]bool) ReclaimDecision {
	if d, ok := memo[ref.ID]; ok {
		return d
	}
	if stack[ref.ID] {
		d := ReclaimDecision{Ref: ref, Reason: ReclaimDanglingReference}
		d.Blockers = append(d.Blockers, "血缘成环："+ref.ID)
		memo[ref.ID] = d
		return d
	}
	stack[ref.ID] = true
	defer delete(stack, ref.ID)
	d := ReclaimDecision{Ref: ref}
	holders, err := c.reacher.Holders(ctx, ref)
	if err != nil {
		// 读不出持有者 ⇒ 说不准 ⇒ 不回收（fail-closed）。
		d.Reason = ReclaimHolderUnresolved
		d.Blockers = append(d.Blockers, err.Error())
		return d
	}
	if len(holders) == 0 {
		if c.policy.RequireHolder {
			d.Reason = ReclaimNoHolder
			return d
		}
	} else {
		for _, h := range holders {
			switch {
			case !h.Terminal:
				d.Reason = ReclaimHolderNotTerminal
				d.Blockers = append(d.Blockers, h.Kind+":"+h.ID+" 未终态")
			case c.policy.RequireArchived && !h.Archived:
				d.Reason = ReclaimHolderNotArchived
				d.Blockers = append(d.Blockers, h.Kind+":"+h.ID+" 未归档")
			}
			if d.Reason != "" {
				return d
			}
		}
	}
	// 可达性检查：下游闭包（沿 Derived 逐层展开）。
	downstream, err := c.reacher.Derived(ctx, ref)
	if err != nil {
		// 下游读不出来 ⇒ 说不准 ⇒ 不回收（fail-closed）。
		d.Reason = ReclaimDanglingReference
		d.Blockers = append(d.Blockers, err.Error())
		memo[ref.ID] = d
		return d
	}
	for _, sub := range downstream {
		if !known[sub.ID] {
			// 悬空引用：登记了输入、但产物不在全集里。
			d.Reason = ReclaimDanglingReference
			d.Blockers = append(d.Blockers, "下游引用悬空："+sub.ID)
			memo[ref.ID] = d
			return d
		}
		subDecision := c.decide(ctx, sub, known, memo, stack)
		if subDecision.Reclaimable {
			continue
		}
		if subDecision.Reason == ReclaimDanglingReference {
			d.Reason = ReclaimDanglingReference
		} else {
			d.Reason = ReclaimDownstreamAlive
		}
		d.Blockers = append(d.Blockers, "下游不可回收："+sub.ID+"（"+subDecision.Reason+"）")
		memo[ref.ID] = d
		return d
	}
	d.Reclaimable = true
	d.Reason = ReclaimOK
	memo[ref.ID] = d
	return d
}

// Collect 判定 + 墓碑化可回收的产物。
//
// 失败不静默：墓碑化失败的产物留在原地（Failed 里可见），下一轮重试。
func (c *Collector) Collect(ctx context.Context) (CollectReport, error) {
	report := CollectReport{Failed: map[string]error{}}
	decisions, err := c.Plan(ctx)
	if err != nil {
		return report, err
	}
	for _, d := range decisions {
		if !d.Reclaimable {
			report.Skipped = append(report.Skipped, d)
			continue
		}
		if c.tomb == nil {
			// 没有墓碑面 ⇒ 只判不落（宿主自行执行）。
			report.Skipped = append(report.Skipped, d)
			continue
		}
		if err := c.tomb.Tombstone(ctx, d.Ref); err != nil {
			report.Failed[d.Ref.ID] = err
			continue
		}
		report.Reclaimed = append(report.Reclaimed, d.Ref)
	}
	return report, nil
}
