package workflow

import (
	"context"
	"sync"

	oekitflow "github.com/oekit/core/workflow"
	"github.com/oekit/pkg/errors"
)

// Future 异步运行句柄（core/workflow AsyncFlow 的组合面）。
//
// 语义：提交后不阻塞调用方；Wait 取结果，Cancel 放弃等待。取消不改变
// 已经落库的进度——快照仍是可续跑的，同 runID 再 Run 即接着跑。
type Future struct {
	inner *oekitflow.Future

	mu  sync.Mutex
	res *Result
	err error
}

// RunAsync 异步执行/续跑一次工作流（控制流力学用 AsyncFlow 的提交形态）。
//
// 与 Run 使用同一套身份与判据：runID 相同即是同一次运行，崩溃/重启后
// 照常从快照续跑。异步只是「谁来等」的差别，不是第二种执行语义。
func (e *Engine) RunAsync(ctx context.Context, runID string, input Values) *Future {
	f := &Future{}
	async := oekitflow.NewAsync(1)
	async.Add(runnableFunc(func(runCtx context.Context) error {
		res, err := e.Run(runCtx, runID, input)
		f.mu.Lock()
		f.res, f.err = res, err
		f.mu.Unlock()
		// 业务结果（含失败）经 Future.Wait 返回，不作为流程错误上抛——
		// AsyncFlow 的错误面是「任务没跑完」，不是「工作流收口为 failed」。
		return nil
	}))
	f.inner = async.RunAsync(ctx)
	return f
}

// Wait 等异步运行结束并返回结果。可重入（底层 Future 缓存结果）。
func (f *Future) Wait(ctx context.Context) (*Result, error) {
	if f == nil || f.inner == nil {
		return nil, errors.New("nil Future")
	}
	if err := f.inner.Wait(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.res == nil && f.err == nil {
		// AsyncFlow 在任务开始前被取消时会静默跳过；「取消不得假成功」，
		// 这里如实报未产生结果。
		return nil, errors.Wrap(context.Canceled, "异步运行未产生结果（在开始前被取消）")
	}
	return f.res, f.err
}

// IsDone 报告任务是否已结束。
func (f *Future) IsDone() bool {
	return f != nil && f.inner != nil && f.inner.IsDone()
}

// Cancel 放弃等待并取消执行（落库进度不受影响，可续跑）。
func (f *Future) Cancel() {
	if f != nil && f.inner != nil {
		f.inner.Cancel()
	}
}
