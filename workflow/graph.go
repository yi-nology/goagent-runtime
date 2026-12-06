package workflow

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/checkpoint"
)

// Kind 节点类别。它决定引擎怎么执行这个节点，而不是「给谁看」的标签。
type Kind string

const (
	// KindAgent 原生 Agent 节点：步骤内跑一次模型自主回合链
	// （agentloop / runtime.Session 由宿主任意注入）。
	KindAgent Kind = "agent"
	// KindScript 脚本节点：宿主注入的 Go 函数（纯计算/确定性步骤）。
	KindScript Kind = "script"
	// KindExternal 外部执行器节点：宿主注入的 Go 函数，语义上代表仓外
	// 执行体（RPC / 容器作业 / 第三方系统）；与 Script 的差异只在分类与
	// 事件面，执行体签名相同。
	KindExternal Kind = "external"
	// KindGate 人工闸节点：第一次执行提交挂起快照，决策经 Resume 落库后
	// 续跑；不在本次执行里完成。
	KindGate Kind = "gate"
	// KindSubWorkflow 子流程节点：节点内跑另一张 Graph，身份是
	// 「父 Run / 节点 / 尝试号」的派生 Run。
	KindSubWorkflow Kind = "subworkflow"
)

func (k Kind) valid() bool {
	switch k {
	case KindAgent, KindScript, KindExternal, KindGate, KindSubWorkflow:
		return true
	}
	return false
}

// ErrorPolicy 节点失败后的处置策略。
type ErrorPolicy string

const (
	// PolicyAbort 失败即中止整次运行（默认）。提交 failed 终态快照；
	// 重跑必须显式 Reopen（内核不自动重开已终结的运行）。
	PolicyAbort ErrorPolicy = "abort"
	// PolicySkip 失败记为该节点 skipped 并继续。它的下游若只依赖它，
	// 会按「上游全 skipped」自动跳过；混依赖（另有一路成功）则照常执行
	// ——此时引用该节点输出的绑定必须是 Optional，否则输入解析失败。
	PolicySkip ErrorPolicy = "skip"
)

func (p ErrorPolicy) valid() bool {
	switch p {
	case "", PolicyAbort, PolicySkip:
		return true
	}
	return false
}

// Ref 输出引用：某个上游节点的一个命名输出。
type Ref struct {
	Node  string
	Field string
}

// Binding 一条输入绑定：把上游输出接到本节点的命名输入上。
type Binding struct {
	From Ref
	// Type 期望类型；空 = 不校验（宿主自担类型）。
	Type ValueType
	// Optional 引用缺失时是否允许缺省（false = 缺失即节点失败）。
	Optional bool
}

// Input 一次节点执行的输入。
type Input struct {
	// Run 本次运行的根输入（Run 调用时给出，随快照持久化）。
	Run Values
	// Values 按本节点 Inputs 声明解析出的命名值。
	Values Values
}

// RunFunc 脚本 / 外部执行器的执行体。
type RunFunc func(ctx context.Context, in Input) (Values, error)

// PromptFunc 由输入构造 Agent 节点的提示词。
type PromptFunc func(ctx context.Context, in Input) (string, error)

// ConditionFunc 节点条件：false = 跳过本节点（不执行、不算失败）。
type ConditionFunc func(ctx context.Context, in Input) (bool, error)

// AgentFunc Agent 节点的执行体：把提示词交给一次 Agent Run，返回终稿。
//
// 典型装配：
//
//	workflow.AgentNode("summary", prompt, func(ctx context.Context, p string) (string, error) {
//	    res, err := session.Run(ctx, p)
//	    if err != nil { return "", err }
//	    return res.Final, nil
//	})
type AgentFunc func(ctx context.Context, prompt string) (string, error)

// GateDecisionFunc 把一次人工决策映射成节点输出。
//
// approved 是宿主的判决；decision 是宿主提交的原始载荷。返回 error 表示
// 决策版式/业务校验不通过——节点按 ErrorPolicy 处置，不会静默放行。
//
// ⚠️ 应实现为**幂等**：决策映射成功、但快照提交前进程退出时，同一令牌
// 的重试会再调一次本函数（决策没有落库就不算收下）。副作用式的映射要
// 用决策载荷里的业务幂等键自保。
type GateDecisionFunc func(ctx context.Context, in Input, approved bool, decision []byte) (Values, error)

// Gate 人工闸配置。
type Gate struct {
	// Prompt 给决策人看的说明（也进挂起事件与快照，便于离线收集）。
	Prompt string
	// PromptFunc 动态说明（非 nil 时优先于 Prompt）。
	PromptFunc PromptFunc
	// OnDecision 决策落库时的映射；nil = 批准记空输出、拒绝判节点失败
	// （按 ErrorPolicy 处置）。
	OnDecision GateDecisionFunc
	// Timeout 决策时限（0 = 不限）。从挂起时刻起算；超时后节点转
	// contract.StatusExpired、运行落 failed，决策不再接受（ErrGateExpired）。
	// 时限由执行器的时钟量取（Engine.Config.Clock 可注入测试时钟）。
	Timeout time.Duration
	// NoInputBinding 关闭「审批绑定输入摘要」的默认行为。
	//
	// 默认开启：挂起时记录节点输入的稳定摘要，Resume 批准时重算并比对；
	// 输入在挂起期间变了（外部篡改/未来上游重跑）⇒ 拒绝恢复（要求重新审批）。
	// 拒绝/退回不受此限——它们不把旧输入当成已批准的事实。
	NoInputBinding bool
}

// Node 图中的一个节点。
//
// 构造优先用 AgentNode / ScriptNode / ExternalNode / GateNode / SubNode，
// 它们会填好 Kind 与类别专属字段并做基本校验。
type Node struct {
	// ID 节点标识（图内唯一、稳定；恢复与重跑都按它定位）。
	ID string
	// Label 展示名（内核不解释；事件与结果带出）。
	Label string
	// Kind 节点类别。
	Kind Kind
	// DependsOn 显式前驱（与 Inputs 引用自动并入的前驱合取）。
	DependsOn []string
	// Inputs 命名输入绑定；引用的上游节点会自动成为前驱。
	Inputs map[string]Binding
	// When 条件：false = 跳过。nil = 总是执行。
	When ConditionFunc
	// MaxAttempts 最大尝试次数（<=1 或 0 = 一次）。
	MaxAttempts int
	// OnError 失败策略（零值 = abort）。
	OnError ErrorPolicy
	// Executor 执行体标识（宿主自定词表，如 codex / claude-code；空 = 未声明）。
	// 本包只携带与投影（事件 step_started 的 executor 键），不解释语义。
	Executor string

	// AgentPrompt Agent 节点的提示词构造（KindAgent）。
	AgentPrompt PromptFunc
	// Agent Agent 节点的执行体（KindAgent）。
	Agent AgentFunc
	// Run 脚本 / 外部执行器（KindScript / KindExternal）。
	Run RunFunc
	// Gate 人工闸（KindGate）。
	Gate *Gate
	// Sub 子流程（KindSubWorkflow）。
	Sub *Graph
	// SubOutput 子流程结果 → 本节点输出；nil = 空输出。
	SubOutput func(res *Result) Values
}

// NodeOption 节点构造选项。
type NodeOption func(*Node)

// WithLabel 设置展示名。
func WithLabel(label string) NodeOption { return func(n *Node) { n.Label = label } }

// WithDependsOn 追加显式前驱。
func WithDependsOn(ids ...string) NodeOption {
	return func(n *Node) { n.DependsOn = append(n.DependsOn, ids...) }
}

// WithInputs 设置输入绑定。
func WithInputs(inputs map[string]Binding) NodeOption {
	return func(n *Node) { n.Inputs = inputs }
}

// WithWhen 设置条件。
func WithWhen(fn ConditionFunc) NodeOption { return func(n *Node) { n.When = fn } }

// WithMaxAttempts 设置最大尝试次数。
func WithMaxAttempts(attempts int) NodeOption {
	return func(n *Node) { n.MaxAttempts = attempts }
}

// WithErrorPolicy 设置失败策略。
func WithErrorPolicy(p ErrorPolicy) NodeOption { return func(n *Node) { n.OnError = p } }

// WithExecutor 设置执行体标识（宿主自定词表，本包只携带）。
func WithExecutor(id string) NodeOption { return func(n *Node) { n.Executor = id } }

// WithSubOutput 设置子流程结果 → 本节点输出的映射。
func WithSubOutput(fn func(res *Result) Values) NodeOption {
	return func(n *Node) { n.SubOutput = fn }
}

// AgentNode 构造原生 Agent 节点。run 通常包一次 session.Run；prompt 可以为
// nil（提示词为空串）。
func AgentNode(id string, prompt PromptFunc, run AgentFunc, opts ...NodeOption) Node {
	n := Node{ID: id, Kind: KindAgent, AgentPrompt: prompt, Agent: run}
	for _, o := range opts {
		o(&n)
	}
	return n
}

// ScriptNode 构造脚本节点。
func ScriptNode(id string, run RunFunc, opts ...NodeOption) Node {
	n := Node{ID: id, Kind: KindScript, Run: run}
	for _, o := range opts {
		o(&n)
	}
	return n
}

// ExternalNode 构造外部执行器节点。
func ExternalNode(id string, run RunFunc, opts ...NodeOption) Node {
	n := Node{ID: id, Kind: KindExternal, Run: run}
	for _, o := range opts {
		o(&n)
	}
	return n
}

// GateNode 构造人工闸节点。
func GateNode(id string, gate Gate, opts ...NodeOption) Node {
	n := Node{ID: id, Kind: KindGate, Gate: &gate}
	for _, o := range opts {
		o(&n)
	}
	return n
}

// SubNode 构造子流程节点。
func SubNode(id string, sub *Graph, opts ...NodeOption) Node {
	n := Node{ID: id, Kind: KindSubWorkflow, Sub: sub}
	for _, o := range opts {
		o(&n)
	}
	return n
}

// Bind 构造一个不校验类型的绑定。
func Bind(node, field string) Binding { return Binding{From: Ref{Node: node, Field: field}} }

// BindTyped 构造一个带期望类型的绑定。
func BindTyped(node, field string, t ValueType) Binding {
	return Binding{From: Ref{Node: node, Field: field}, Type: t}
}

// BindOptional 构造一个可缺省的绑定。
func BindOptional(node, field string) Binding {
	return Binding{From: Ref{Node: node, Field: field}, Optional: true}
}

// Graph 一张确定性的节点图。
//
// 图在 NewGraph 时完成校验并**深拷贝**：构造后改动入参切片/map 不影响
// 已建好的图（装配事实在构造点钉死）。
type Graph struct {
	nodes []Node
	index map[string]int
}

// NewGraph 建图并校验（装配期 fail fast）。
func NewGraph(nodes ...Node) (*Graph, error) {
	g := &Graph{index: make(map[string]int, len(nodes))}
	if len(nodes) == 0 {
		return nil, errors.New("工作流图没有任何节点（空图不是一次可执行的流程）")
	}
	g.nodes = make([]Node, 0, len(nodes))
	for _, n := range nodes {
		n = cloneNode(n)
		if err := validateNode(n); err != nil {
			return nil, err
		}
		if _, dup := g.index[n.ID]; dup {
			return nil, errors.Newf("节点 ID 重复: %s", n.ID)
		}
		g.index[n.ID] = len(g.nodes)
		g.nodes = append(g.nodes, n)
	}
	if err := g.validateEdges(); err != nil {
		return nil, err
	}
	if err := g.validateAcyclic(); err != nil {
		return nil, err
	}
	if err := g.validateSubgraphs(map[*Graph]bool{}); err != nil {
		return nil, err
	}
	return g, nil
}

// cloneNode 深拷贝节点的可变容器（切片 / map / Gate / Sub 指针保留共享，
// 子图在 NewGraph 时已不可变）。
func cloneNode(n Node) Node {
	n.DependsOn = append([]string(nil), n.DependsOn...)
	if n.Inputs != nil {
		inputs := make(map[string]Binding, len(n.Inputs))
		for k, v := range n.Inputs {
			inputs[k] = v
		}
		n.Inputs = inputs
	}
	if n.Gate != nil {
		gate := *n.Gate
		n.Gate = &gate
	}
	return n
}

// validateNode 校验单个节点的类别专属字段。
func validateNode(n Node) error {
	if strings.TrimSpace(n.ID) == "" {
		return errors.New("节点 ID 不能为空")
	}
	if !n.Kind.valid() {
		return errors.Newf("节点 %s 的类别不在词表内: %q", n.ID, string(n.Kind))
	}
	if n.MaxAttempts < 0 {
		return errors.Newf("节点 %s 的最大尝试次数不能为负: %d", n.ID, n.MaxAttempts)
	}
	if !n.OnError.valid() {
		return errors.Newf("节点 %s 的失败策略不在词表内: %q", n.ID, string(n.OnError))
	}
	for name, b := range n.Inputs {
		if strings.TrimSpace(name) == "" {
			return errors.Newf("节点 %s 有空的输入名", n.ID)
		}
		if strings.TrimSpace(b.From.Node) == "" || strings.TrimSpace(b.From.Field) == "" {
			return errors.Newf("节点 %s 的输入 %s 引用不完整（需要节点 ID 与字段名）", n.ID, name)
		}
		if b.Type != "" && !b.Type.Valid() {
			return errors.Newf("节点 %s 的输入 %s 期望类型不在词表内: %q", n.ID, name, string(b.Type))
		}
	}
	switch n.Kind {
	case KindAgent:
		if n.Agent == nil {
			return errors.Newf("Agent 节点 %s 缺少执行体", n.ID)
		}
		if n.Run != nil || n.Gate != nil || n.Sub != nil {
			return errors.Newf("Agent 节点 %s 只能有 Agent 执行体（类别字段混用）", n.ID)
		}
	case KindScript, KindExternal:
		if n.Run == nil {
			return errors.Newf("节点 %s 缺少执行体", n.ID)
		}
		if n.Agent != nil || n.Gate != nil || n.Sub != nil {
			return errors.Newf("节点 %s 只能有 Run 执行体（类别字段混用）", n.ID)
		}
	case KindGate:
		if n.Gate == nil {
			return errors.Newf("人工闸节点 %s 缺少 Gate 配置", n.ID)
		}
		if n.Run != nil || n.Agent != nil || n.Sub != nil {
			return errors.Newf("人工闸节点 %s 只能有 Gate 配置（类别字段混用）", n.ID)
		}
	case KindSubWorkflow:
		if n.Sub == nil {
			return errors.Newf("子流程节点 %s 缺少子图", n.ID)
		}
		if n.Run != nil || n.Agent != nil || n.Gate != nil {
			return errors.Newf("子流程节点 %s 只能有子图（类别字段混用）", n.ID)
		}
	}
	return nil
}

// validateEdges 校验显式依赖与输入引用的目标存在、无自依赖。
func (g *Graph) validateEdges() error {
	for _, n := range g.nodes {
		for _, dep := range n.DependsOn {
			if dep == n.ID {
				return errors.Newf("节点 %s 依赖了自己", n.ID)
			}
			if _, ok := g.index[dep]; !ok {
				return errors.Newf("节点 %s 的显式依赖不存在: %s", n.ID, dep)
			}
		}
		for name, b := range n.Inputs {
			if b.From.Node == n.ID {
				return errors.Newf("节点 %s 的输入 %s 引用了自己的输出", n.ID, name)
			}
			if _, ok := g.index[b.From.Node]; !ok {
				return errors.Newf("节点 %s 的输入 %s 引用了不存在的节点: %s", n.ID, name, b.From.Node)
			}
		}
	}
	return nil
}

// validateAcyclic 依赖图必须无环（环 = 没有可执行的起点）。
func (g *Graph) validateAcyclic() error {
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[string]int, len(g.nodes))
	var visit func(id string, path []string) error
	visit = func(id string, path []string) error {
		switch color[id] {
		case gray:
			return errors.Newf("依赖图存在环: %s → %s", strings.Join(path, " → "), id)
		case black:
			return nil
		}
		color[id] = gray
		for _, dep := range g.deps(id) {
			if err := visit(dep, append(path, id)); err != nil {
				return err
			}
		}
		color[id] = black
		return nil
	}
	for _, n := range g.nodes {
		if err := visit(n.ID, nil); err != nil {
			return err
		}
	}
	return nil
}

// validateSubgraphs 拒绝子图自引用（同指针出现在自己的后代里 = 无限递归）。
func (g *Graph) validateSubgraphs(seen map[*Graph]bool) error {
	if seen[g] {
		return errors.New("子流程图引用了自己（无限递归）")
	}
	seen[g] = true
	defer delete(seen, g)
	for _, n := range g.nodes {
		if n.Kind != KindSubWorkflow {
			continue
		}
		if err := n.Sub.validateSubgraphs(seen); err != nil {
			return errors.Wrap(err, "子流程校验失败", "node", n.ID)
		}
	}
	return nil
}

// Nodes 返回图内节点（按声明顺序的深拷贝：改返回值不影响已建好的图）。
func (g *Graph) Nodes() []Node {
	out := make([]Node, len(g.nodes))
	for i, n := range g.nodes {
		out[i] = cloneNode(n)
	}
	return out
}

// Node 按 ID 取节点（深拷贝，理由同 Nodes）。
func (g *Graph) Node(id string) (Node, bool) {
	i, ok := g.index[id]
	if !ok {
		return Node{}, false
	}
	return cloneNode(g.nodes[i]), true
}

// Index 节点在声明顺序里的位置（-1 = 不存在）。
func (g *Graph) Index(id string) int {
	if i, ok := g.index[id]; ok {
		return i
	}
	return -1
}

// deps 节点的有效前驱集：显式 DependsOn ∪ 输入引用的上游节点（排序去重）。
//
// 引用即依赖是**结构保证**：变量能读到的上游，一定在执行顺序与恢复可信
// 边界里；不会出现「读了上游却没声明依赖」导致恢复时读到半截输出。
func (g *Graph) deps(id string) []string {
	n, ok := g.Node(id)
	if !ok {
		return nil
	}
	set := make(map[string]bool, len(n.DependsOn)+len(n.Inputs))
	for _, dep := range n.DependsOn {
		if strings.TrimSpace(dep) != "" {
			set[dep] = true
		}
	}
	for _, b := range n.Inputs {
		if strings.TrimSpace(b.From.Node) != "" {
			set[b.From.Node] = true
		}
	}
	out := make([]string, 0, len(set))
	for dep := range set {
		out = append(out, dep)
	}
	sort.Strings(out)
	return out
}

// stepDefs 投影成 kernel 的编排图声明。
//
// 无前驱的节点显式标 Isolated：checkpoint.BuildPlan 的零值语义是**有序步骤
// 链**，不标的话并行根节点会被当成链、合法的乱序完成集会被判失序而整体
// 重跑（kernel 的 deps.go 写明了这条）。
func (g *Graph) stepDefs() []checkpoint.StepDef {
	out := make([]checkpoint.StepDef, 0, len(g.nodes))
	for _, n := range g.nodes {
		deps := g.deps(n.ID)
		out = append(out, checkpoint.StepDef{
			ID:        n.ID,
			Label:     n.Label,
			DependsOn: deps,
			Isolated:  len(deps) == 0,
		})
	}
	return out
}
