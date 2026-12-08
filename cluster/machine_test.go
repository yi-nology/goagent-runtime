package cluster

import (
	"testing"
	"time"
)

// TestNewRemoteExecutorRejectsIncompleteConfig 装配期 fail fast：缺身份 /
// 缺模型面 / 缺 DSN 都是编程错误，不许等到第一次心跳或认领才炸
// （与 Cluster 的装配闸同款；pglease 同款纪律：身份校验在触库之前）。
func TestNewRemoteExecutorRejectsIncompleteConfig(t *testing.T) {
	if _, err := NewRemoteExecutor(t.Context(), RemoteConfig{}, "postgres://x/y"); err == nil {
		t.Fatal("缺执行机身份却装配成功（应在装配期拒绝）")
	}
	if _, err := NewRemoteExecutor(t.Context(), RemoteConfig{ID: "m-1"}, "postgres://x/y"); err == nil {
		t.Fatal("缺模型面却装配成功（应在装配期拒绝）")
	}
	if _, err := NewRemoteExecutor(t.Context(), RemoteConfig{ID: "m-1", Model: stubModel{}}, ""); err == nil {
		t.Fatal("缺 DSN 却装配成功（应在装配期拒绝）")
	}
	if _, err := NewRemoteExecutor(t.Context(), RemoteConfig{
		ID: "m-1", Model: stubModel{}, LeaseRenewTimeout: -time.Second,
	}, "postgres://x/y"); err == nil {
		t.Fatal("负 LeaseRenewTimeout 却装配成功（应在装配期拒绝）")
	}
}

// TestRemoteWithDefaults 零值走默认（不猜宿主意图，但执行槽与上报必须
// 同源：宿主没声明上限就按 DefaultMaxConcurrent 装配并如实上报同一数）。
func TestRemoteWithDefaults(t *testing.T) {
	cfg := remoteWithDefaults(RemoteConfig{})
	if cfg.MaxConcurrent != DefaultMaxConcurrent {
		t.Fatalf("并发上限缺省不对：got=%d want=%d", cfg.MaxConcurrent, DefaultMaxConcurrent)
	}
	if cfg.LeaseTTL != DefaultLeaseTTL {
		t.Fatalf("认领租约缺省不对：got=%s want=%s", cfg.LeaseTTL, DefaultLeaseTTL)
	}
	if cfg.HeartbeatTTL != DefaultHeartbeatTTL {
		t.Fatalf("心跳租约缺省不对：got=%s want=%s", cfg.HeartbeatTTL, DefaultHeartbeatTTL)
	}
	if cfg.HeartbeatInterval != DefaultHeartbeatInterval {
		t.Fatalf("心跳间隔缺省不对：got=%s want=%s", cfg.HeartbeatInterval, DefaultHeartbeatInterval)
	}
	if cfg.Schema != DefaultSchema {
		t.Fatalf("schema 缺省不对：got=%q want=%q", cfg.Schema, DefaultSchema)
	}
	// 显式声明不被缺省覆盖（如实声明：宿主说的算）。
	full := remoteWithDefaults(RemoteConfig{
		MaxConcurrent:     7,
		LeaseTTL:          time.Second,
		HeartbeatTTL:      2 * time.Second,
		HeartbeatInterval: 300 * time.Millisecond,
		Schema:            "custom",
	})
	if full.MaxConcurrent != 7 || full.LeaseTTL != time.Second ||
		full.HeartbeatTTL != 2*time.Second || full.HeartbeatInterval != 300*time.Millisecond ||
		full.Schema != "custom" {
		t.Fatalf("显式声明被缺省覆盖：got=%+v", full)
	}
}
