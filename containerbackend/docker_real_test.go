package containerbackend

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/backend"
)

// TestDockerRealIsolation 真实 Docker 引擎验收（不是假引擎回归面）：
//
// 需要本机可用的 Docker 引擎与一个「ENTRYPOINT 为 /bin/sh、内含 /sys」的
// 本地镜像；设置 GAK_DOCKER_E2E_IMAGE 后运行，例如：
//
//	printf 'FROM <local-base>\nENTRYPOINT ["/bin/sh"]\n' > /tmp/Dockerfile
//	docker build -t gak-probe:local /tmp
//	GAK_DOCKER_E2E_IMAGE=gak-probe:local GAK_DOCKER_E2E_ENDPOINT=unix://$HOME/.docker/run/docker.sock \
//	  go test ./containerbackend -run TestDockerRealIsolation -v
//
// 未设置镜像时显式 skip（不伪造「实测」结论）；设置后任何失败都是红。
func TestDockerRealIsolation(t *testing.T) {
	image := os.Getenv("GAK_DOCKER_E2E_IMAGE")
	if image == "" {
		t.Skip("未设置 GAK_DOCKER_E2E_IMAGE：真实 Docker 隔离验收需要本地镜像（见用例注释）")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	var opts []DockerOption
	if ep := os.Getenv("GAK_DOCKER_E2E_ENDPOINT"); ep != "" {
		opts = append(opts, WithEndpoint(ep))
	}
	d := NewDocker(opts...)
	res, err := d.Exec(ctx, backend.Job{
		Image:       image,
		Args:        []string{"-c", "echo docker-ok; ls /sys/class/net"},
		ExecutionID: "e2e-docker-1",
	})
	if err != nil {
		t.Fatalf("真实 Docker 执行失败：%v", err)
	}
	if !res.OK || res.ExitCode != 0 {
		t.Fatalf("作业未成功：ok=%v code=%d stderr=%s", res.OK, res.ExitCode, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "docker-ok") {
		t.Fatalf("stdout 未包含预期标记：%q", res.Stdout)
	}
	// 隔离证据：network=none 下不出现 eth0（只有 lo 与内核隧道占位）。
	if strings.Contains(res.Stdout, "eth0") {
		t.Fatalf("network=none 下仍出现 eth0，隔离面未被兑现：%q", res.Stdout)
	}
}
