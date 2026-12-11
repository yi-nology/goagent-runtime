package profile_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/agent/roundguard"
	"github.com/yi-nology/goagent-kernel/backend"
	"github.com/yi-nology/goagent-kernel/controlplane"
	"github.com/yi-nology/goagent-kernel/delegate"
	"github.com/yi-nology/goagent-kernel/runner"

	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/profile"
	"github.com/yi-nology/goagent-runtime/runtime"
	"github.com/yi-nology/goagent-runtime/workspace"
)

func baseProfile() profile.Profile {
	return profile.Profile{
		ID:      "independent-reviewer",
		Version: 1,
		Executor: profile.Executor{
			Type:         profile.ExecutorNative,
			Provider:     "native",
			Model:        "default",
			MinIsolation: backend.IsolationContainer,
		},
		Workspace: profile.Workspace{
			Scope:    workspace.ScopeRun,
			Access:   profile.AccessReadOnly,
			Backend:  "k8s",
			ReadOnly: []string{"in/"},
		},
		Permissions: profile.Permissions{
			Network:    profile.NetworkNone,
			Filesystem: profile.AccessReadOnly,
		},
		Credentials: []profile.CredentialRef{{Ref: "review-cred"}},
		Budget: profile.Budget{
			MaxDuration:  "600s",
			MaxTokens:    32000,
			MaxRounds:    8,
			MaxToolCalls: 20,
		},
		Output: profile.Output{SchemaRef: "review-result-v1"},
		Capabilities: profile.Capabilities{
			Required: []delegate.Capability{"structured-output"},
			Commands: []controlplane.CommandType{controlplane.ActionPause, controlplane.ActionResume},
		},
	}
}

func baseDescriptor() runner.Descriptor {
	return runner.Descriptor{
		ID:           "native-1",
		Capabilities: []delegate.Capability{"structured-output"},
		Isolation:    backend.IsolationContainer,
		Commands:     controlplane.CommandSupport{Pause: true, Resume: true},
		Capacity:     runner.Resources{CPU: 4, MemoryBytes: 1 << 30, Slots: 2},
	}
}

type validatorFunc func(ctx context.Context, content []byte) error

func (f validatorFunc) Validate(ctx context.Context, content []byte) error { return f(ctx, content) }

type fakeSchemas struct {
	validator profile.Validator
	err       error
	refs      []string
}

func (s *fakeSchemas) Resolve(_ context.Context, ref string) (profile.Validator, error) {
	s.refs = append(s.refs, ref)
	return s.validator, s.err
}

type fakeCredentials struct {
	env  map[string][]string
	err  error
	refs []string
}

func (c *fakeCredentials) Resolve(_ context.Context, ref profile.CredentialRef) ([]string, error) {
	c.refs = append(c.refs, ref.Ref)
	if c.err != nil {
		return nil, c.err
	}
	return c.env[ref.Ref], nil
}

func baseBinding(p profile.Profile) profile.Binding {
	return profile.Binding{
		Profile:    p,
		Descriptor: baseDescriptor(),
		Available:  runner.Resources{CPU: 2, MemoryBytes: 1 << 29, Slots: 1},
		Schemas: &fakeSchemas{validator: validatorFunc(func(_ context.Context, content []byte) error {
			if string(content) == "bad" {
				return errors.New("not valid json")
			}
			return nil
		})},
		Credentials: &fakeCredentials{env: map[string][]string{
			"review-cred": {"API_TOKEN=super-secret"},
		}},
	}
}

func TestParseJSONStrict(t *testing.T) {
	raw := `{
	  "id":"independent-reviewer","version":1,
	  "executor":{"type":"native","provider":"native","model":"default","min_isolation":2},
	  "workspace":{"scope":"run","access":"read-only","backend":"k8s","read_only":["in/"]},
	  "permissions":{"network":"none","filesystem":"read-only"},
	  "credentials":[{"ref":"review-cred"}],
	  "budget":{"max_duration":"600s","max_tokens":32000,"max_rounds":8,"max_tool_calls":20},
	  "output":{"schema_ref":"review-result-v1"},
	  "capabilities":{"required":["structured-output"],"commands":["pause","resume"]}
	}`
	p, err := profile.ParseJSON([]byte(raw))
	if err != nil {
		t.Fatalf("合法 JSON 被拒: %v", err)
	}
	if p.Executor.MinIsolation != backend.IsolationContainer || p.Budget.MaxRounds != 8 {
		t.Fatalf("解析结果不对: %+v", p)
	}

	if _, err := profile.ParseJSON([]byte(`{"id":"x","version":1,"bogus":true}`)); !errors.Is(err, profile.ErrInvalidProfile) {
		t.Fatalf("未知字段应拒: %v", err)
	}
	if _, err := profile.ParseJSON([]byte(raw + ` {}`)); !errors.Is(err, profile.ErrInvalidProfile) {
		t.Fatalf("末尾多余内容应拒: %v", err)
	}
	if _, err := profile.ParseJSON([]byte(`{"id":"x","version":2}`)); !errors.Is(err, profile.ErrUnsupportedVersion) {
		t.Fatalf("未知版本应拒: %v", err)
	}
}

func TestProfileValidateRejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*profile.Profile)
		want   error
	}{
		{"空 ID", func(p *profile.Profile) { p.ID = "" }, profile.ErrInvalidProfile},
		// 身份串判据冻结（#223：判据随 stringx 收编迁入，判据集逐字不变）。
		{"ID 含首尾空白", func(p *profile.Profile) { p.ID = " p1 " }, profile.ErrInvalidProfile},
		{"ID 含换行", func(p *profile.Profile) { p.ID = "p\n1" }, profile.ErrInvalidProfile},
		{"ID 含 NUL", func(p *profile.Profile) { p.ID = "p\x001" }, profile.ErrInvalidProfile},
		{"版本 0", func(p *profile.Profile) { p.Version = 0 }, profile.ErrUnsupportedVersion},
		{"版本 2", func(p *profile.Profile) { p.Version = 2 }, profile.ErrUnsupportedVersion},
		{"执行体类型", func(p *profile.Profile) { p.Executor.Type = "bogus" }, profile.ErrInvalidProfile},
		{"外部执行体缺 provider", func(p *profile.Profile) {
			p.Executor.Type = profile.ExecutorExternalHarness
			p.Executor.Provider = ""
		}, profile.ErrInvalidProfile},
		{"隔离越界", func(p *profile.Profile) {
			p.Executor.MinIsolation = backend.Isolation(99)
		}, profile.ErrInvalidProfile},
		{"作用域", func(p *profile.Profile) { p.Workspace.Scope = "bogus" }, profile.ErrInvalidProfile},
		{"访问档", func(p *profile.Profile) { p.Workspace.Access = "bogus" }, profile.ErrInvalidProfile},
		{"只读声明可写区", func(p *profile.Profile) { p.Workspace.Writable = []string{"out/"} }, profile.ErrInvalidProfile},
		{"共享只读可写", func(p *profile.Profile) {
			p.Workspace.Scope = workspace.ScopeSharedReadOnly
			p.Workspace.Access = profile.AccessReadWrite
			p.Workspace.Writable = []string{"out/"}
			p.Permissions.Filesystem = profile.AccessReadWrite
		}, profile.ErrInvalidProfile},
		{"隔离可写无区", func(p *profile.Profile) {
			p.Workspace.Scope = workspace.ScopeIsolatedWritable
			p.Workspace.Access = profile.AccessReadWrite
			p.Workspace.Writable = nil
			p.Permissions.Filesystem = profile.AccessReadWrite
		}, profile.ErrInvalidProfile},
		{"绝对路径", func(p *profile.Profile) {
			p.Workspace.Access = profile.AccessReadWrite
			p.Workspace.Writable = []string{"/abs/"}
			p.Permissions.Filesystem = profile.AccessReadWrite
		}, profile.ErrInvalidProfile},
		{"网络档", func(p *profile.Profile) { p.Permissions.Network = "bogus" }, profile.ErrInvalidProfile},
		{"allowlist 无规则", func(p *profile.Profile) { p.Permissions.Network = profile.NetworkAllowlist }, profile.ErrInvalidProfile},
		{"none 带规则", func(p *profile.Profile) { p.Permissions.Rules = []string{"x"} }, profile.ErrInvalidProfile},
		{"文件系统不一致", func(p *profile.Profile) { p.Permissions.Filesystem = profile.AccessReadWrite }, profile.ErrInvalidProfile},
		{"负 token", func(p *profile.Profile) { p.Budget.MaxTokens = -1 }, profile.ErrInvalidProfile},
		{"负回合", func(p *profile.Profile) { p.Budget.MaxRounds = -1 }, profile.ErrInvalidProfile},
		{"非法时长", func(p *profile.Profile) { p.Budget.MaxDuration = "600" }, profile.ErrInvalidProfile},
		{"空凭证", func(p *profile.Profile) { p.Credentials = []profile.CredentialRef{{}} }, profile.ErrInvalidProfile},
		{"重复凭证", func(p *profile.Profile) {
			p.Credentials = []profile.CredentialRef{{Ref: "a"}, {Ref: "a"}}
		}, profile.ErrInvalidProfile},
		{"空能力", func(p *profile.Profile) {
			p.Capabilities.Required = []delegate.Capability{""}
		}, profile.ErrInvalidProfile},
		{"重复能力", func(p *profile.Profile) {
			p.Capabilities.Required = []delegate.Capability{"x"}
			p.Capabilities.Optional = []delegate.Capability{"x"}
		}, profile.ErrInvalidProfile},
		{"非法指令", func(p *profile.Profile) {
			p.Capabilities.Commands = []controlplane.CommandType{"bogus"}
		}, profile.ErrInvalidProfile},
		{"schema 换行", func(p *profile.Profile) { p.Output.SchemaRef = "a\nb" }, profile.ErrInvalidProfile},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := baseProfile()
			tc.mutate(&p)
			err := p.Validate()
			if !errors.Is(err, tc.want) {
				t.Fatalf("错误 = %v，want %v", err, tc.want)
			}
		})
	}
}

func TestResolveSettings(t *testing.T) {
	p := baseProfile()
	binding := baseBinding(p)
	settings, err := binding.Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if settings.Budget.MaxRounds != 8 || settings.Budget.MaxToolCalls != 20 {
		t.Fatalf("预算映射不对: %+v", settings.Budget)
	}
	if settings.Limits.MaxDuration != 10*time.Minute || settings.Limits.MaxTokens != 32000 {
		t.Fatalf("宿主执行限额不对: %+v", settings.Limits)
	}
	if len(settings.CredentialEnv) != 1 || settings.CredentialEnv[0] != "API_TOKEN=super-secret" {
		t.Fatalf("凭证环境不对: %v", settings.CredentialEnv)
	}
	if settings.Output == nil {
		t.Fatal("输出校验器未解析")
	}
	if err := settings.ValidateOutput(context.Background(), "bad"); err == nil {
		t.Fatal("不合规输出应被拒")
	}
	if err := settings.ValidateOutput(context.Background(), "good"); err != nil {
		t.Fatalf("合规输出被拒: %v", err)
	}
	if settings.Executor.ID != "native-1" || settings.Workspace.Scope != workspace.ScopeRun {
		t.Fatalf("装配结果不对: %+v", settings)
	}

	// Profile 与 Settings.Profile 都不含解析值。
	rawProfile, _ := json.Marshal(p)
	if strings.Contains(string(rawProfile), "super-secret") {
		t.Fatalf("Profile JSON 泄露凭证值: %s", rawProfile)
	}
	rawSettings, _ := json.Marshal(settings.Profile)
	if strings.Contains(string(rawSettings), "super-secret") {
		t.Fatalf("Settings.Profile JSON 泄露凭证值: %s", rawSettings)
	}
}

func TestResolveCapabilityMismatch(t *testing.T) {
	p := baseProfile()
	cases := []struct {
		name   string
		mutate func(*runner.Descriptor)
		detail string
	}{
		{"缺能力", func(d *runner.Descriptor) { d.Capabilities = nil }, "缺能力"},
		{"缺指令", func(d *runner.Descriptor) {
			d.Commands = controlplane.CommandSupport{Pause: true}
		}, "不支持指令"},
		{"隔离不足", func(d *runner.Descriptor) { d.Isolation = backend.IsolationProcess }, "隔离档"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			binding := baseBinding(p)
			tc.mutate(&binding.Descriptor)
			_, err := binding.Resolve(context.Background())
			if !errors.Is(err, profile.ErrCapabilityMismatch) {
				t.Fatalf("应 ErrCapabilityMismatch: %v", err)
			}
			if !strings.Contains(err.Error(), tc.detail) {
				t.Fatalf("拒绝原因不可判（缺 %q）: %v", tc.detail, err)
			}
			if strings.Contains(err.Error(), "super-secret") {
				t.Fatalf("能力错误泄露凭证值: %v", err)
			}
		})
	}

	// 可选能力不参与拒绝。
	p.Capabilities.Optional = []delegate.Capability{"session-resume"}
	if _, err := baseBinding(p).Resolve(context.Background()); err != nil {
		t.Fatalf("可选能力缺失不应拒绝: %v", err)
	}
}

func TestResolveCredentialFailures(t *testing.T) {
	p := baseProfile()
	binding := baseBinding(p)
	binding.Credentials = nil
	if _, err := binding.Resolve(context.Background()); !errors.Is(err, profile.ErrNoCredentialResolver) {
		t.Fatalf("缺凭证解析器应拒: %v", err)
	}

	p.Credentials = []profile.CredentialRef{{Ref: "a"}, {Ref: "b"}}
	binding = baseBinding(p)
	binding.Credentials = &fakeCredentials{env: map[string][]string{
		"a": {"TOKEN=one"},
		"b": {"TOKEN=two"},
	}}
	_, err := binding.Resolve(context.Background())
	if !errors.Is(err, profile.ErrCredentialConflict) {
		t.Fatalf("重复环境键应 ErrCredentialConflict: %v", err)
	}
	for _, secret := range []string{"one", "two"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("凭证冲突错误泄露值 %q: %v", secret, err)
		}
	}
}

func TestResolveOutputFailures(t *testing.T) {
	p := baseProfile()
	binding := baseBinding(p)
	binding.Schemas = nil
	if _, err := binding.Resolve(context.Background()); !errors.Is(err, profile.ErrNoSchemaResolver) {
		t.Fatalf("缺 schema 解析器应拒: %v", err)
	}

	binding = baseBinding(p)
	binding.Schemas = &fakeSchemas{validator: nil}
	if _, err := binding.Resolve(context.Background()); !errors.Is(err, profile.ErrNoSchemaResolver) {
		t.Fatalf("空校验器应拒: %v", err)
	}

	// 没有声明输出契约 ⇒ 不需要解析器。
	p.Output.SchemaRef = ""
	binding = baseBinding(p)
	binding.Schemas = nil
	settings, err := binding.Resolve(context.Background())
	if err != nil || settings.OutputValidator() != nil {
		t.Fatalf("无输出契约不应要求 schema: err=%v", err)
	}
}

// TestFourFormsShareSettings 同一份 Settings 喂给 Runtime/Cluster/Remote/
// SessionOptions：预算与输出校验行为一致。
func TestFourFormsShareSettings(t *testing.T) {
	settings, err := baseBinding(baseProfile()).Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	outputValidator := settings.OutputValidator()
	if outputValidator == nil {
		t.Fatal("输出校验器为空")
	}

	runtimeCfg := runtime.Config{
		Model:           fixedModel{content: "bad"},
		Budget:          settings.Budget,
		OutputValidator: outputValidator,
	}
	sessionOpts := runtime.SessionOptions{
		ID:              "profile-session",
		Budget:          &settings.Budget,
		OutputValidator: outputValidator,
	}
	clusterCfg := cluster.Config{
		Model:           fixedModel{content: "bad"},
		Budget:          settings.Budget,
		OutputValidator: outputValidator,
	}
	remoteCfg := cluster.RemoteConfig{
		ID:              "remote-1",
		Model:           fixedModel{content: "bad"},
		Budget:          settings.Budget,
		OutputValidator: outputValidator,
	}

	for name, budget := range map[string]roundguard.Budget{
		"runtime": runtimeCfg.Budget,
		"session": *sessionOpts.Budget,
		"cluster": clusterCfg.Budget,
		"remote":  remoteCfg.Budget,
	} {
		if !reflect.DeepEqual(budget, settings.Budget) {
			t.Fatalf("%s 预算不一致: %+v vs %+v", name, budget, settings.Budget)
		}
	}
	for name, validate := range map[string]func(context.Context, string) error{
		"runtime": runtimeCfg.OutputValidator,
		"session": sessionOpts.OutputValidator,
		"cluster": clusterCfg.OutputValidator,
		"remote":  remoteCfg.OutputValidator,
	} {
		if validate == nil || validate(context.Background(), "bad") == nil {
			t.Fatalf("%s 输出校验行为不一致", name)
		}
		if err := validate(context.Background(), "good"); err != nil {
			t.Fatalf("%s 合规输出被拒: %v", name, err)
		}
	}

	// 真实消费：Runtime 用同一份 Settings 跑出不合规终答 ⇒ failed，不是
	// succeeded。
	rt, err := runtime.NewEmbedded(runtimeCfg)
	if err != nil {
		t.Fatalf("装配 Runtime: %v", err)
	}
	defer func() { _ = rt.Close() }()
	res, err := rt.Run(context.Background(), "profile-run", "开始")
	if err == nil {
		t.Fatal("不合规输出应上抛错误")
	}
	if res == nil || res.Status != "failed" || res.Final != "" {
		t.Fatalf("不合规输出不应被当成 succeeded: %+v", res)
	}
}

type fixedModel struct{ content string }

func (m fixedModel) Chat(context.Context, chat.ChatRequest) (chat.ChatResponse, error) {
	return chat.ChatResponse{Content: m.content}, nil
}
