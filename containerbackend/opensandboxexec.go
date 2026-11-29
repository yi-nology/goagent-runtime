// opensandboxexec.go —— 执行面（execd）管道：命令请求体、SSE 收流与就绪探测。
//
// 拆分只为满足单文件 400 行阈值。自报与步骤契约在 opensandbox.go；
// lifecycle 请求骨架在 opensandboxwire.go；禁网面在 opensandboxegress.go。
package containerbackend

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/oekit/pkg/errors"
)

// osbCommandBody execd 命令请求体。argv 与 command 二选一——本实现只用 argv
// （与 backend.Job.Args 的 exec 形态对齐，不经 shell）。
type osbCommandBody struct {
	Argv    []string          `json:"argv,omitempty"`
	Cwd     string            `json:"cwd,omitempty"`
	Timeout int64             `json:"timeout,omitempty"` // 毫秒（线上契约单位）
	Env     map[string]string `json:"envs,omitempty"`
}

// osbSSEEvent 执行流事件的 JSON 形态（NDJSON 行与 data: 帧共用同一载荷）。
type osbSSEEvent struct {
	Type     string       `json:"type"`
	Text     string       `json:"text"`
	ExitCode *int         `json:"exit_code"`
	Error    *osbSSEError `json:"error"`
}

// osbSSEError error 事件的明细（非零退出走 error.exit_code，不是 exit_code）。
type osbSSEError struct {
	Name     string `json:"ename"`
	Value    string `json:"evalue"`
	ExitCode *int   `json:"exit_code"`
}

// osbRunResult 一次命令执行的收流结果。terminalSeen=false 表示流里没有终态
// 事件——命令是否跑完不可判，属基础设施故障而不是作业失败。
type osbRunResult struct {
	cmdID          string
	stdout         string
	stderr         string
	exitCode       int
	ok             bool
	commandTimeout bool
	terminalSeen   bool
}

// pingExecd 执行面就绪探测（GET /ping）。
func (o *OpenSandbox) pingExecd(ctx context.Context, execdURL string, headers map[string]string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, execdURL+"/ping", nil)
	if err != nil {
		return errors.Wrap(ErrOpenSandboxCall, "containerbackend: 构造就绪探测失败: "+err.Error())
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := o.client.Do(req)
	if err != nil {
		return errors.Wrap(ErrOpenSandboxCall, "containerbackend: 执行面不可达: "+err.Error())
	}
	defer func() { _ = resp.Body.Close() }()
	return osbExecdExpectOK(resp)
}

// osbExecdExpectOK execd 非 2xx 即错（execd 与 lifecycle 各有鉴权面，报错分名）。
func osbExecdExpectOK(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<12))
	return errors.Wrap(ErrOpenSandboxCall, fmt.Sprintf("containerbackend: execd 返回 %s: %s",
		resp.Status, strings.TrimSpace(string(msg))))
}

// runCommand 在沙箱内执行一条命令（POST execd /command），收 SSE 流到终态。
func (o *OpenSandbox) runCommand(ctx context.Context, execdURL string, headers map[string]string, body osbCommandBody) (osbRunResult, error) {
	buf, err := json.Marshal(body)
	if err != nil {
		return osbRunResult{}, errors.Wrap(ErrOpenSandboxCall, "containerbackend: 编码命令请求失败: "+err.Error())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, execdURL+"/command", bytes.NewReader(buf))
	if err != nil {
		return osbRunResult{}, errors.Wrap(ErrOpenSandboxCall, "containerbackend: 构造命令请求失败: "+err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := o.client.Do(req)
	if err != nil {
		return osbRunResult{}, errors.Wrap(ErrOpenSandboxCall, "containerbackend: execd 不可达: "+err.Error())
	}
	defer func() { _ = resp.Body.Close() }()
	if err := osbExecdExpectOK(resp); err != nil {
		return osbRunResult{}, err
	}
	return osbParseCommandStream(resp.Body)
}

// osbParseCommandStream 解析执行流：逐事件拼 stdout/stderr，认准终态。
//
// 帧形态两条都认（与官方 SDK streaming.go 同口径）：
//
//   - NDJSON（execd 的实际形态）：一行一个裸 JSON 对象——Content-Type 虽是
//     text/event-stream，字节面不是 data: 帧；
//   - spec 的 SSE 形态：data: 前缀行 + 空行分隔（多行 data 以 \n 连接）。
//
// 终态只有两种（spec 明言）：execution_complete（成功，exit 0）与 error
// （失败，非零退出走 error.exit_code）。流结束而不带终态 = 连接中断/服务端
// 异常——「读到流尾」不等于「跑完了」，响亮报错，不装作成功也不装作失败。
func osbParseCommandStream(r io.Reader) (osbRunResult, error) {
	var (
		res      osbRunResult
		out      strings.Builder
		errOut   strings.Builder
		data     []string
		terminal bool
		first    = true
	)
	handle := func(payload string) {
		var ev osbSSEEvent
		if json.Unmarshal([]byte(payload), &ev) != nil {
			return // 非 JSON 载荷：不认（与 SDK 同口径的容错面，不当事件）
		}
		switch ev.Type {
		case "init":
			res.cmdID = ev.Text
		case "stdout":
			out.WriteString(ev.Text)
		case "stderr":
			errOut.WriteString(ev.Text)
		case "execution_complete":
			res.ok = true
			if ev.ExitCode != nil {
				res.exitCode = *ev.ExitCode
			}
			terminal = true
		case "error":
			res.exitCode = -1 // 不谎报 0：error 不带 exit_code 时退出码不可知
			if ev.Error != nil {
				if ev.Error.ExitCode != nil {
					res.exitCode = *ev.Error.ExitCode
				}
				if ev.Error.Name == "CommandTimeout" {
					res.commandTimeout = true
				}
				if ev.Error.Name != "" || ev.Error.Value != "" {
					if errOut.Len() > 0 {
						errOut.WriteString("\n")
					}
					errOut.WriteString(ev.Error.Name + ": " + ev.Error.Value)
				}
			}
			terminal = true
		}
	}
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadString('\n')
		line = strings.TrimRight(line, "\r\n")
		if first {
			line = strings.TrimPrefix(line, "\ufeff") // SSE 允许流首一个 BOM
			first = false
		}
		switch {
		case line == "" && len(data) > 0:
			handle(strings.Join(data, "\n"))
			data = data[:0]
		case strings.HasPrefix(line, "{"):
			handle(line) // NDJSON：逐行即事件，立即派发（不等空行）
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
		if terminal || err != nil {
			break
		}
	}
	if !terminal && len(data) > 0 {
		handle(strings.Join(data, "\n")) // 流尾收口：尾事件不带空行也要认（SDK 同口径）
	}
	if !terminal {
		return res, errors.Wrap(ErrOpenSandboxCall,
			"containerbackend: execd 流未见终态事件（连接中断或服务端异常）——命令是否跑完不可判")
	}
	res.stdout = out.String()
	res.stderr = errOut.String()
	res.terminalSeen = true
	return res, nil
}
