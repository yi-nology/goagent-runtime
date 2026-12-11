// Package casretry —— CAS 竞争重试口径的仓内单源（workspace 与 control 曾各
// 持一份逐字同形的配置：重试次数、零退避、哨兵判定）。
//
// 判据写一次，哨兵由各包在包装层带入（ErrStale 在 workspace 与 control 各是
// 各的哨兵）——上游 oekit/concurrency 补齐哨兵预设构造子后，本包整体改指。
// 生命周期: Experimental（内部共享判据包，不对外导出）
package casretry

import (
	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/errors"
)

// Attempts CAS 竞争重试次数（不是忙等：每次重试都重新读视图，条件变化会以
// 明确哨兵返回）。
const Attempts = 4

// Config CAS 竞争统一重试口径：只对 sentinel 重试、零退避、ctx 感知。
//
// sentinel 由各包传入——同一份口径、不同包各自的哨兵。
func Config(sentinel error) retry.Config {
	return retry.Config{
		Attempts: Attempts,
		Retryable: func(err error) bool {
			return errors.Is(err, sentinel)
		},
	}
}
