package workflow

import (
	"context"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/sop"
)

// ArtifactBinder 宿主提供的**产物引用接缝**（K-03 失效传播的运行时消费）。
//
// Runtime 不生产产物内容（存储 SPI 在 artifactstore），但重跑判定需要知道
// 「这一步当时消费了哪一版上游、产出了哪一版」。宿主按 workflow 事件把
// 引用登记进自己的产物存储后，通过本接缝提供给执行器：
//
//   - Records：该 run 已登记的各步骤 `sop.StepRecord`（实际消费/产出的 Ref）；
//   - CurrentRefs：各步骤**当前**的权威产出引用（产物被覆盖/重跑后变化）。
//
// nil = 不启用摘要失效（旧行为不变）；一旦配置，`Rerun` 在重开前先判失效，
// 判定失败（读取/记录不一致）**fail-closed**，不猜测。
type ArtifactBinder interface {
	// Records 返回 run 已登记的步骤产物记录（键为节点 ID）。
	Records(ctx context.Context, runID string) (map[string]sop.StepRecord, error)
	// CurrentRefs 返回各节点当前产出的权威引用（键为节点 ID）。
	CurrentRefs(ctx context.Context, runID string) (map[string]artifact.Ref, error)
}

// Stale 按产物摘要判定已完成节点是否失效（K-03 `sop.Invalidate` 的运行时入口）。
//
// 返回失效节点（按版本顺序）；未配置 ArtifactBinder 时返回 nil（无可判据）。
// 纯读：不修改快照、不重开；`Rerun` 会把结果并入重开集合。
//
// 无产物记录的已完成节点默认 **fail-closed**（无法判定 ⇒ 进重开集），
// 与 kernel `sop.Invalidate` 的缺省口径一致——静默放行等于把「可能已陈旧的
// 结论」当成可信输入。
func (e *Engine) Stale(ctx context.Context, runID string) ([]string, error) {
	if e.cfg.Artifacts == nil {
		return nil, nil
	}
	if runID == "" {
		return nil, ErrRunIDRequired
	}
	st, exists, err := e.loadState(ctx, runID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil // 从未执行：没有可失效的结论
	}
	if verr := e.bindVersion(st); verr != nil {
		return nil, verr
	}
	records, err := e.cfg.Artifacts.Records(ctx, runID)
	if err != nil {
		return nil, errors.Wrap(err, "读取产物记录失败（失效判定 fail-closed）", "run_id", runID)
	}
	current, err := e.cfg.Artifacts.CurrentRefs(ctx, runID)
	if err != nil {
		return nil, errors.Wrap(err, "读取当前产物引用失败（失效判定 fail-closed）", "run_id", runID)
	}
	sopState := e.sopRunState(st, records)
	_, invalid, err := sop.Invalidate(e.sopVersion, sopState, stepRefs(current), sop.InvalidateOptions{})
	if err != nil {
		return nil, errors.Wrap(err, "产物失效判定失败", "run_id", runID)
	}
	out := make([]string, 0, len(invalid))
	for _, id := range invalid {
		out = append(out, string(id))
	}
	return out, nil
}

// sopRunState 把 runtime 快照状态投影成 kernel 的 RunState（只读）。
func (e *Engine) sopRunState(st *runState, records map[string]sop.StepRecord) sop.RunState {
	st.mu.Lock()
	defer st.mu.Unlock()

	done := make([]sop.StepID, 0, len(st.done))
	var skipped []sop.StepID
	for _, id := range st.done {
		done = append(done, sop.StepID(id))
		if st.nodeStatus[id] == contract.StatusSkipped {
			skipped = append(skipped, sop.StepID(id))
		}
	}
	attempts := make(map[sop.StepID]sop.AttemptID, len(st.attempts))
	for id, n := range st.attempts {
		if n > 0 {
			attempts[sop.StepID(id)] = sop.AttemptID(n)
		}
	}
	recs := make(map[sop.StepID]sop.StepRecord, len(records))
	for id, rec := range records {
		recs[sop.StepID(id)] = rec
	}
	return sop.RunState{
		RunID:         st.runID,
		Definition:    e.sopVersion.Definition(),
		Version:       e.sopVersion.ID(),
		VersionDigest: e.sopVersion.Digest(),
		Status:        st.status,
		Done:          done,
		Skipped:       skipped,
		Attempts:      attempts,
		Records:       recs,
	}
}

func stepRefs(in map[string]artifact.Ref) map[sop.StepID]artifact.Ref {
	out := make(map[sop.StepID]artifact.Ref, len(in))
	for id, ref := range in {
		out[sop.StepID(id)] = ref
	}
	return out
}
