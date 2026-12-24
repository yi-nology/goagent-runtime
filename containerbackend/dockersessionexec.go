// dockersessionexec.go —— 会话驻留容器的执行管道：exec 实例创建/启动/
// inspect 与 hijack 流的多路复用拆流（issue #66）。
//
// 拆分只为满足单文件 400 行阈值：语义（创建/对账/销毁的步骤契约）在
// dockersession.go。hijack 流的接法：引擎以 101 Switching Protocols 应答，
// Go 的 http.Client 把底层连接作为 io.ReadWriteCloser 暴露在 resp.Body 上。
package containerbackend

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/httpjson"
)

// dockerExecCreateBody 引擎 exec 实例的创建请求体（只声明本实现用得到的
// 字段）。AttachStdout/Stderr 恒真：会话调用的产出就是 stdout/stderr 两路。
type dockerExecCreateBody struct {
	Cmd          []string `json:"Cmd"`
	Env          []string `json:"Env,omitempty"`
	WorkingDir   string   `json:"WorkingDir,omitempty"`
	AttachStdout bool     `json:"AttachStdout"`
	AttachStderr bool     `json:"AttachStderr"`
}

// dockerExecStartBody exec 启动请求体（Detach=false：输出走 hijack 流）。
type dockerExecStartBody struct {
	Detach bool `json:"Detach"`
}

// dockerExecState 引擎 exec 实例的 inspect 切片（退出码 + 是否仍在跑）。
type dockerExecState struct {
	ExitCode int
	Running  bool
}

// createExec 创建 exec 实例（不启动）。
func (d *Docker) createExec(ctx context.Context, containerID string, call SessionCall) (string, error) {
	body := dockerExecCreateBody{
		Cmd:          call.Args,
		Env:          call.Env,
		WorkingDir:   call.WorkDir,
		AttachStdout: true,
		AttachStderr: true,
	}
	resp, err := d.engineRequest(ctx, http.MethodPost, "/containers/"+url.PathEscape(containerID)+"/exec", body, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := expectOK(resp); err != nil {
		return "", err
	}
	var created struct {
		ID    string `json:"Id"`
		Error string `json:"message"`
	}
	if err := httpjson.DecodeJSON(resp, &created, 0); err != nil {
		return "", errors.Wrap(ErrEngineCall, "containerbackend: 解析 exec 创建应答失败: "+err.Error())
	}
	if created.ID == "" {
		return "", errors.Wrap(ErrEngineCall, "containerbackend: 引擎拒绝创建 exec 实例: "+created.Error)
	}
	return created.ID, nil
}

// startExec 启动 exec 实例并接住 hijack 流。
//
// 引擎以 101 Switching Protocols 应答（Connection: Upgrade 请求面），Go 的
// http.Client 把底层连接作为 ReadWriteCloser 暴露在 resp.Body 上：读侧即
// stdout/stderr 的多路复用流（进程退出即 EOF），写侧是 stdin（本实现不喂）。
func (d *Docker) startExec(ctx context.Context, execID string) (io.ReadWriteCloser, error) {
	buf, err := json.Marshal(dockerExecStartBody{Detach: false})
	if err != nil {
		return nil, errors.Wrap(ErrEngineCall, "containerbackend: 编码 exec 启动请求失败: "+err.Error())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		d.engineURL("/exec/"+url.PathEscape(execID)+"/start", nil), bytes.NewReader(buf))
	if err != nil {
		return nil, errors.Wrap(ErrEngineCall, "containerbackend: 构造 exec 启动请求失败: "+err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "tcp")
	resp, err := d.client.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			// 调用方取消：请求失败**不是引擎故障**（判据已定＝取消）——按取消
			// 上抛。exec 实例可能已被启动（结果不明），进程级后果由容器生命
			// 周期兜底（issue #122 的同一口径）。
			return nil, errors.Wrap(ctxErr, "containerbackend: exec 启动被调用方取消")
		}
		// 传输失败：exec 实例可能已被启动（结果不明）——进程级后果由容器
		// 生命周期兜底（本流程已不再等待它），这里按基础设施故障上抛。
		return nil, errors.Wrap(ErrEngineCall, "containerbackend: 引擎不可达: "+err.Error())
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		defer func() { _ = resp.Body.Close() }()
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<12))
		return nil, errors.Wrap(ErrEngineCall, fmt.Sprintf(
			"containerbackend: exec 启动未升级流（%s）: %s", resp.Status, strings.TrimSpace(string(msg))))
	}
	rwc, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		_ = resp.Body.Close()
		return nil, errors.Wrap(ErrEngineCall, "containerbackend: 引擎 hijack 流不可双向（客户端栈不支持）")
	}
	// body 所有权移交调用方（读到引擎关流的 EOF）——这里不再 Close。
	return rwc, nil
}

// inspectExec 读 exec 实例的退出码与运行态。
func (d *Docker) inspectExec(ctx context.Context, execID string) (dockerExecState, error) {
	resp, err := d.engineRequest(ctx, http.MethodGet, "/exec/"+url.PathEscape(execID)+"/json", nil, nil)
	if err != nil {
		return dockerExecState{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := expectOK(resp); err != nil {
		return dockerExecState{}, err
	}
	var st struct {
		ExitCode int  `json:"ExitCode"`
		Running  bool `json:"Running"`
	}
	if err := httpjson.DecodeJSON(resp, &st, 0); err != nil {
		return dockerExecState{}, errors.Wrap(ErrEngineCall, "containerbackend: 解析 exec 状态应答失败: "+err.Error())
	}
	return dockerExecState{ExitCode: st.ExitCode, Running: st.Running}, nil
}

// readExecStream 读到引擎关流（EOF）为止，把多路复用流拆成 stdout/stderr。
//
// EOF = 执行进程退出、引擎关流（正常收场路）；ctx 取消 = 墙钟/调用方收场
// （已读到的字节原样带回，主流程按 context.Cause 分流预算收场）；其余读
// 错误 = 传输故障上抛。
func readExecStream(ctx context.Context, rwc io.ReadWriteCloser) (string, string, error) {
	defer func() { _ = rwc.Close() }()
	raw := make([]byte, 0, 4096)
	buf := make([]byte, 4096)
	for {
		if err := ctx.Err(); err != nil {
			o, e := demuxLogs(raw)
			return o, e, nil
		}
		n, err := rwc.Read(buf)
		if n > 0 {
			raw = append(raw, buf[:n]...)
		}
		if err == io.EOF {
			stdout, stderr := demuxLogs(raw)
			return stdout, stderr, nil
		}
		if err != nil {
			// ctx 已取消的读错误按取消处理（连接随取消断开是预期收场路）。
			if ctxErr := ctx.Err(); ctxErr != nil {
				o, e := demuxLogs(raw)
				return o, e, nil
			}
			return "", "", errors.Wrap(ErrEngineCall, "containerbackend: 读取 exec 流失败: "+err.Error())
		}
	}
}
