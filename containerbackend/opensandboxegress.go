// opensandboxegress.go —— 禁网面（Egress=denied）的装配与校验。
//
// # 声明面 / 验证面分离（与 k8sjobegress 同一条纪律，issue #262 的方向）
//
// 策略被服务接受 ≠ 数据面生效：fsb 后端**不回报** enforcementMode（spec 明言
// "Fsb does not report live enforcement state or enforcementMode"），读回只能
// 证「策略形态落对了」，证不了「流量真的被拦」。故：
//
//  1. 声明面门禁：Egress() 只在「禁网装配 + 探测装配」齐备时报 denied
//     （见 OpenSandbox.Egress）；
//  2. 创建即下发 deny-all networkPolicy（缺省无策略 = allow-all，spec 明言
//     「omitted or empty, the sidecar starts in allow-all mode」）；
//  3. 创建后读回：GET networkpolicy，断言 defaultAction=deny 且无放行规则，
//     不符即拒绝执行（fail-closed）——挡住的是改写面（mutating webhook 同类）；
//  4. 探测实测：作业前跑注入的探测命令，exit 0 = 出站被阻断才放行作业——
//     这才是数据面证明，读回证明不了的它来。
package containerbackend

import (
	"context"
	"net/http"
	"strings"

	"github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/httpjson"
)

// ErrOpenSandboxEgress 禁网面校验失败（策略读回不符 / 出站探测未通过）。
//
// 属于「作业声明违反安全策略」：执行阶段响亮拒绝，不降级执行——降级会让
// 「声明了禁网」与「实际能出网」之间没有信号。
var ErrOpenSandboxEgress = errors.New("containerbackend: opensandbox 禁网面校验失败")

// osbNetworkRule 一条出站规则（action: allow|deny；target: FQDN/*/IP/CIDR）。
type osbNetworkRule struct {
	Action string `json:"action"`
	Target string `json:"target,omitempty"`
}

// osbNetworkPolicy 出站策略（defaultAction 缺省 deny——但「不下发」是
// allow-all，两个缺省方向相反，故本实现禁网时**显式下发**）。
type osbNetworkPolicy struct {
	DefaultAction string           `json:"defaultAction"`
	Egress        []osbNetworkRule `json:"egress,omitempty"`
}

// osbPolicyStatus 策略读回应答（fsb 不带 enforcementMode，见文件头）。
type osbPolicyStatus struct {
	Policy osbNetworkPolicy `json:"policy"`
}

// osbDenyAllPolicy 全拒策略：defaultAction=deny 且无放行规则。
func osbDenyAllPolicy() *osbNetworkPolicy {
	return &osbNetworkPolicy{DefaultAction: "deny"}
}

// verifyEgress 禁网面校验（读回 + 探测）。仅在禁网装配开启时被 Exec 调用；
// 探测未装配时只做读回——声明面已按兜不住降级，但纵深防御的策略仍要落对。
func (o *OpenSandbox) verifyEgress(ctx context.Context, sandboxID, execdURL string, headers map[string]string) error {
	if err := o.verifyEgressPolicy(ctx, sandboxID); err != nil {
		return err
	}
	if len(o.probe) == 0 {
		return nil
	}
	run, err := o.runCommand(ctx, execdURL, headers, osbCommandBody{Argv: o.probe})
	if err != nil {
		return errors.Wrap(ErrOpenSandboxEgress, "containerbackend: 出站探测无法判定（按兜不住处理）: "+err.Error())
	}
	if !run.ok || run.exitCode != 0 {
		return errors.Wrap(ErrOpenSandboxEgress,
			"containerbackend: 出站探测未通过（exit≠0 = 连上外部或探测自身不可判，一律 fail-closed）")
	}
	return nil
}

// verifyEgressPolicy 策略读回校验：断言落库形态就是「本沙箱的全拒策略」。
// 读回失败 / 形态不符一律拒绝执行（fail-closed）。
func (o *OpenSandbox) verifyEgressPolicy(ctx context.Context, sandboxID string) error {
	resp, err := o.osbRequest(ctx, http.MethodGet, "/sandboxes/"+sandboxID+"/networkpolicy", nil)
	if err != nil {
		return errors.Wrap(ErrOpenSandboxEgress, "containerbackend: 策略读回失败（fail-closed）: "+err.Error())
	}
	defer func() { _ = resp.Body.Close() }()
	if err := osbExpectOK(resp); err != nil {
		return errors.Wrap(ErrOpenSandboxEgress, "containerbackend: 策略读回失败（fail-closed）: "+err.Error())
	}
	var st osbPolicyStatus
	if err := httpjson.DecodeJSON(resp, &st, 0); err != nil {
		return errors.Wrap(ErrOpenSandboxEgress, "containerbackend: 策略读回应答不可解析（fail-closed）: "+err.Error())
	}
	if st.Policy.DefaultAction != "deny" {
		return errors.Wrap(ErrOpenSandboxEgress,
			"containerbackend: 策略读回形态不符——defaultAction="+st.Policy.DefaultAction+"，要求 deny")
	}
	for _, r := range st.Policy.Egress {
		if strings.EqualFold(r.Action, "allow") {
			return errors.Wrap(ErrOpenSandboxEgress,
				"containerbackend: 策略读回形态不符——存在放行规则（target="+r.Target+"），全拒策略不许带放行")
		}
	}
	return nil
}
