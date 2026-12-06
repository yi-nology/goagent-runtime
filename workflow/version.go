package workflow

import (
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/sop"
)

// buildSopVersion 把 runtime 的 Graph 投影成 kernel 的不可变版本身份。
//
// 这是 K-01 的**真实消费**：运行快照绑定 Definition/Version/Digest，恢复时
// 由 Engine 校验；升级图（或同名版本内容变化）不得作用到在跑实例。
//
// 投影边界（如实声明）：
//   - 步骤/依赖/输入绑定/类别/失败策略/尝试次数/执行体进入版本摘要；
//   - When 是宿主函数（不可序列化），只投影为固定的 "runtime:func" 引用——
//     条件函数体变化**不改变**自动派生版本；需要精确绑定时宿主显式给
//     Config.VersionID（版本升级必须换 ID）；
//   - 子流程递归建版本，父图引用子图的 VersionRef；
//   - Gate 的 Timeout/NoInputBinding 等 runtime 专有配置不进 sop 摘要，同上
//     由宿主显式 VersionID 承担。
func buildSopVersion(g *Graph, def sop.DefinitionID, ver sop.VersionID) (*sop.Version, error) {
	steps, err := sopSteps(g, def)
	if err != nil {
		return nil, err
	}
	if ver == "" {
		// 内容寻址：先用 draft 算摘要，再把摘要当 VersionID 重建。
		draft, derr := sop.NewVersion(def, "draft", steps)
		if derr != nil {
			return nil, errors.Wrap(derr, "工作流版本草稿非法")
		}
		ver = sop.VersionID(draft.Digest())
	}
	return sop.NewVersion(def, ver, steps)
}

// sopSteps 把图的节点投影成 sop.Step（图必须已通过 NewGraph 校验）。
func sopSteps(g *Graph, def sop.DefinitionID) ([]sop.Step, error) {
	out := make([]sop.Step, 0, len(g.nodes))
	for _, n := range g.nodes {
		step := sop.Step{
			ID:          sop.StepID(n.ID),
			Label:       n.Label,
			Kind:        sopKind(n.Kind),
			DependsOn:   sopIDs(g.deps(n.ID)),
			MaxAttempts: n.MaxAttempts,
			Executor:    n.Executor,
		}
		if len(step.DependsOn) == 0 {
			step.Isolated = true
		}
		for name, b := range n.Inputs {
			step.Inputs = append(step.Inputs, sop.InputRef{
				Name:     name,
				From:     sop.OutputRef{Step: sop.StepID(b.From.Node), Name: b.From.Field},
				Required: !b.Optional,
			})
		}
		if n.When != nil {
			// 函数不可序列化：固定引用只表示「有条件」，函数体变化由显式
			// VersionID 承担（见函数注释）。
			step.When = "runtime:func"
		}
		switch {
		case n.MaxAttempts > 1:
			step.FailurePolicy = sop.FailRetry
		case n.OnError == PolicySkip:
			step.FailurePolicy = sop.FailSkip
		default:
			step.FailurePolicy = sop.FailAbort
		}
		if n.Kind == KindSubWorkflow {
			childDef := sop.DefinitionID(string(def) + "/" + n.ID)
			child, err := buildSopVersion(n.Sub, childDef, "")
			if err != nil {
				return nil, errors.Wrap(err, "子流程图版本身份构建失败", "node", n.ID)
			}
			ref := child.Ref()
			step.Sub = &ref
		}
		out = append(out, step)
	}
	return out, nil
}

func sopKind(k Kind) sop.NodeKind {
	switch k {
	case KindAgent:
		return sop.KindAgent
	case KindExternal:
		return sop.KindExternalExecutor
	case KindGate:
		return sop.KindHumanGate
	case KindSubWorkflow:
		return sop.KindSubWorkflow
	default:
		return sop.KindScript
	}
}

func sopIDs(ids []string) []sop.StepID {
	out := make([]sop.StepID, len(ids))
	for i, id := range ids {
		out[i] = sop.StepID(id)
	}
	return out
}
