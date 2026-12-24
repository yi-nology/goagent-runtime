// opensandboxwire.go —— OpenSandbox 实现的传输管道：lifecycle 请求骨架、
// 作业→创建请求体的映射、沙箱生命周期调用与端点解析。
//
// 拆分只为满足单文件 400 行阈值（自报与步骤契约在 opensandbox.go，执行面在
// opensandboxexec.go，禁网面在 opensandboxegress.go）。宿主改造接法时先读
// opensandbox.go 的映射注释。
package containerbackend

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/httpjson"

	"github.com/oagentkit/guardx/backend"
)

// openSandboxAPIVersion lifecycle API 版本前缀（线上契约取值，SDK constants 同值）。
const openSandboxAPIVersion = "v1"

// osbImageSpec 创建请求的镜像声明（digest 引用原样携带——钉住什么跑什么，
// 后端不得把 digest 换成浮动 tag）。
type osbImageSpec struct {
	URI string `json:"uri"`
}

// osbHostVolume 挂载的宿主路径后端（服务侧另有路径白名单，本包的
// MountPolicy 是本地闸——两道闸方向一致，都不替对方兜底）。
type osbHostVolume struct {
	Path string `json:"path"`
}

// osbVolume 一条挂载声明（name 须为 DNS label 词表，按序号派生）。
type osbVolume struct {
	Name      string        `json:"name"`
	MountPath string        `json:"mountPath"`
	ReadOnly  bool          `json:"readOnly,omitempty"`
	Host      osbHostVolume `json:"host"`
}

// osbCreateBody 创建沙箱请求体（只声明本实现用得到的字段；其余按服务缺省）。
type osbCreateBody struct {
	Image          *osbImageSpec     `json:"image"`
	Timeout        int               `json:"timeout"` // 秒（线上契约单位；≥60）
	ResourceLimits map[string]string `json:"resourceLimits"`
	Env            map[string]string `json:"env,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	EntryPoint     []string          `json:"entrypoint"`
	NetworkPolicy  *osbNetworkPolicy `json:"networkPolicy,omitempty"`
	Volumes        []osbVolume       `json:"volumes,omitempty"`
}

// osbSandboxStatus 沙箱生命周期状态（状态词表会扩充，未知值兜在 osbLiveState）。
type osbSandboxStatus struct {
	State string `json:"state"`
}

// osbSandboxRef 沙箱标识与生命周期状态（创建应答 / 查询 / 列表同形）。
type osbSandboxRef struct {
	ID     string           `json:"id"`
	Status osbSandboxStatus `json:"status"`
}

// osbListResponse 列表应答（分页形；对账只看第一页——同标识的活沙箱至多一份）。
type osbListResponse struct {
	Items []osbSandboxRef `json:"items"`
}

// osbEndpoint 执行面端点解析应答：endpoint + 鉴权头（原样带给 execd，
// 不复用 lifecycle 的 API Key——两面鉴权互不相干）。直连形态下 headers
// 可整体缺省（无鉴权头，实测如此），nil map 按空处理。
type osbEndpoint struct {
	Endpoint string            `json:"endpoint"`
	Headers  map[string]string `json:"headers"`
}

// osbRequest 一次 lifecycle 调用的骨架：拼 /v1 URL、编码请求体、带鉴权头。
func (o *OpenSandbox) osbRequest(ctx context.Context, method, path string, body any) (*http.Response, error) {
	u := o.endpoint + "/" + openSandboxAPIVersion + path
	var rd io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return nil, errors.Wrap(ErrOpenSandboxCall, "containerbackend: 编码请求体失败: "+err.Error())
		}
		rd = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return nil, errors.Wrap(ErrOpenSandboxCall, "containerbackend: 构造请求失败: "+err.Error())
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if o.apiKey != "" {
		req.Header.Set("OPEN-SANDBOX-API-KEY", o.apiKey)
	}
	resp, err := o.client.Do(req)
	if err != nil {
		return nil, errors.Wrap(ErrOpenSandboxCall, "containerbackend: OpenSandbox 不可达: "+err.Error())
	}
	return resp, nil
}

// osbExpectOK lifecycle 非 2xx 即错（错误体 {code,message} 原样带进报错）。
func osbExpectOK(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<12))
	return errors.Wrap(ErrOpenSandboxCall, fmt.Sprintf("containerbackend: OpenSandbox 返回 %s: %s",
		resp.Status, strings.TrimSpace(string(msg))))
}

// createSandbox 创建沙箱（POST /v1/sandboxes，成功码 202）。
//
// 创建结果分级（与 k8sjobidem 同一形状，issue #263 的方向）：
// rejected（4xx）= 一定没建成；uncertain（传输失败 / 5xx）= 可能已建成 ⇒
// 不做任何清理猜测，留给执行标识对账兜底。
func (o *OpenSandbox) createSandbox(ctx context.Context, j backend.Job, env map[string]string) (string, error) {
	body := o.buildCreateBody(j, env)
	resp, err := o.osbRequest(ctx, http.MethodPost, "/sandboxes", body)
	if err != nil {
		return "", errors.Wrap(ErrOpenSandboxCall, "containerbackend: 创建结果不确定（沙箱可能已建成，对账兜底）: "+err.Error())
	}
	defer func() { _ = resp.Body.Close() }()
	switch {
	case resp.StatusCode == http.StatusAccepted:
		// 成功：202 + 创建应答
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return "", osbExpectOK(resp) // 一定没建成（rejected）
	default:
		return "", errors.Wrap(ErrOpenSandboxCall,
			fmt.Sprintf("containerbackend: 创建结果不确定（%s，沙箱可能已建成，对账兜底）", resp.Status))
	}
	var created osbSandboxRef
	if err := httpjson.DecodeJSON(resp, &created, 0); err != nil {
		return "", errors.Wrap(ErrOpenSandboxCall, "containerbackend: 解析创建应答失败: "+err.Error())
	}
	if created.ID == "" {
		return "", errors.Wrap(ErrOpenSandboxCall, "containerbackend: 创建应答没有沙箱标识")
	}
	return created.ID, nil
}

// buildCreateBody 作业 → 创建请求体的映射（映射语义见 opensandbox.go 的包头注释）。
func (o *OpenSandbox) buildCreateBody(j backend.Job, env map[string]string) osbCreateBody {
	body := osbCreateBody{
		Image:      &osbImageSpec{URI: j.Image},
		Timeout:    o.sandboxTTLFor(j.Budget.WallClock),
		EntryPoint: keepAliveEntrypoint,
		Env:        env,
		Metadata:   osbMetadata(j.ExecutionID),
	}
	limits := make(map[string]string, len(o.limits)+1)
	for k, v := range o.limits {
		limits[k] = v
	}
	if j.Budget.MaxMemory > 0 {
		limits["memory"] = strconv.FormatInt(j.Budget.MaxMemory, 10) // 字节计数（线上契约接受 bytes 或量词串）
	}
	body.ResourceLimits = limits
	for i, m := range j.Mounts {
		body.Volumes = append(body.Volumes, osbVolume{
			Name:      "vol-" + strconv.Itoa(i),
			MountPath: m.Target,
			ReadOnly:  m.ReadOnly,
			Host:      osbHostVolume{Path: m.Source},
		})
	}
	if o.egressDeny {
		body.NetworkPolicy = osbDenyAllPolicy()
	}
	return body
}

// sandboxTTLFor 沙箱 TTL（秒）：装配值为泄漏兜底，作业墙钟更大时取大者——
// TTL 永远不裁掉一个预算内的合法作业；spec 下限 60 秒。
func (o *OpenSandbox) sandboxTTLFor(wall time.Duration) int {
	ttl := o.ttl
	if ttl < openSandboxMinTTL {
		ttl = openSandboxMinTTL
	}
	if wall > 0 {
		need := int(wall/time.Second) + 60
		if need > ttl {
			ttl = need
		}
	}
	return ttl
}

// osbMetadata 沙箱元数据：执行标识骑进 metadata（对账按它认人），name 给人看。
func osbMetadata(executionID string) map[string]string {
	m := map[string]string{"name": "gak-" + strconv.FormatInt(time.Now().UnixNano(), 36)}
	if executionID != "" {
		m["name"] = "gak-" + executionID
		m["execution-id"] = executionID
	}
	return m
}

// findLiveByExecutionID 按 metadata 执行标识对账：返回同标识的活沙箱。
//
// 未知状态按「活着」算——不重复创建，比复用一个语义不明的沙箱更安全
// （spec 明言状态词表会扩充，客户端必须兜住未知值）。
func (o *OpenSandbox) findLiveByExecutionID(ctx context.Context, executionID string) (string, bool, error) {
	meta := url.Values{"execution-id": {executionID}}.Encode()
	q := url.Values{"metadata": {meta}, "page": {"1"}, "pageSize": {"20"}}.Encode()
	resp, err := o.osbRequest(ctx, http.MethodGet, "/sandboxes?"+q, nil)
	if err != nil {
		return "", false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := osbExpectOK(resp); err != nil {
		return "", false, err
	}
	var list osbListResponse
	if err := httpjson.DecodeJSON(resp, &list, 0); err != nil {
		return "", false, errors.Wrap(ErrOpenSandboxCall, "containerbackend: 解析列表应答失败: "+err.Error())
	}
	for _, it := range list.Items {
		if osbLiveState(it.Status.State) {
			return it.ID, true, nil
		}
	}
	return "", false, nil
}

// osbLiveState 沙箱是否还在（终态：Stopping / Terminated / Failed）。
func osbLiveState(state string) bool {
	switch state {
	case "Stopping", "Terminated", "Failed":
		return false
	default:
		return true
	}
}

// deleteSandbox 销毁沙箱（DELETE，204 = 接受、清理异步；404 = 已不在，幂等）。
func (o *OpenSandbox) deleteSandbox(ctx context.Context, id string) error {
	resp, err := o.osbRequest(ctx, http.MethodDelete, "/sandboxes/"+id, nil)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return osbExpectOK(resp)
}

// waitReady 等执行面就绪：端点解析 + /ping 通了才算（异步供给形态下
// 「创建成功」≠「execd 已就绪」）。
//
// 轮询节拍与超时/取消交由 oekit/concurrency/retry.Poll 承接（零 timer 泄漏）：
// 探测失败不算「轮询终止」——继续探，直到就绪、超时或被取消。
func (o *OpenSandbox) waitReady(ctx context.Context, sandboxID string) (string, map[string]string, error) {
	var (
		endpoint string
		headers  map[string]string
		lastErr  error
	)
	err := retry.Poll(ctx, o.pollEvery, o.readyWait, func() (bool, error) {
		ep, err := o.resolveExecd(ctx, sandboxID)
		if err == nil {
			if err = o.pingExecd(ctx, ep.Endpoint, ep.Headers); err == nil {
				endpoint, headers = ep.Endpoint, ep.Headers
				return true, nil
			}
		}
		lastErr = err
		return false, nil
	})
	if err == nil {
		return endpoint, headers, nil
	}
	if errors.Is(err, retry.ErrTimeout) {
		if lastErr == nil {
			lastErr = err
		}
		return "", nil, errors.Wrap(ErrOpenSandboxCall,
			"containerbackend: 执行面就绪等待超时: "+lastErr.Error())
	}
	return "", nil, errors.Wrap(ErrOpenSandboxCall,
		"containerbackend: 等待执行面就绪被取消: "+err.Error())
}

// resolveExecd 解析 execd 端点（GET /v1/sandboxes/{id}/endpoints/{port}）。
func (o *OpenSandbox) resolveExecd(ctx context.Context, sandboxID string) (*osbEndpoint, error) {
	resp, err := o.osbRequest(ctx, http.MethodGet,
		"/sandboxes/"+sandboxID+"/endpoints/"+strconv.Itoa(openSandboxExecdPort), nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := osbExpectOK(resp); err != nil {
		return nil, err
	}
	var ep osbEndpoint
	if err := httpjson.DecodeJSON(resp, &ep, 0); err != nil {
		return nil, errors.Wrap(ErrOpenSandboxCall, "containerbackend: 解析端点应答失败: "+err.Error())
	}
	if ep.Endpoint == "" {
		return nil, errors.Wrap(ErrOpenSandboxCall, "containerbackend: 端点应答没有地址")
	}
	ep.Endpoint = o.osbNormalizeExecdURL(ep.Endpoint)
	return &ep, nil
}

// osbNormalizeExecdURL 拼执行面基址：端点应答可能不带 scheme（spec 的
// {endpoint-host}/sandboxes/{id}/port/{port} 形态），按 lifecycle 基址的
// scheme 补齐（官方 SDK 同一处理，见 sandbox.go 的 HasPrefix(http) 判定）。
func (o *OpenSandbox) osbNormalizeExecdURL(endpoint string) string {
	ep := strings.TrimRight(endpoint, "/")
	if strings.HasPrefix(ep, "http://") || strings.HasPrefix(ep, "https://") {
		return ep
	}
	scheme := "http"
	if s, _, ok := strings.Cut(o.endpoint, "://"); ok {
		scheme = s
	}
	return scheme + "://" + ep
}
