package control

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"

	"github.com/oekit/pkg/errors"
)

// FileStore 单机文件参考实现：一个 JSON 文件保存全部会话控制状态。
//
// 写入走「同目录临时文件 + 原子改名」，单进程内由互斥锁串行；跨进程不提供
// 锁语义（多副本请用共享存储实现 Store 契约）。它覆盖的是「进程重启后未
// 消费指令还在」这条验收，不是生产级多副本存储。
type FileStore struct {
	path string
	mu   sync.Mutex
}

// OpenFile 打开（或创建）一个文件存储。目录不存在时自动创建。
func OpenFile(path string) (*FileStore, error) {
	if path == "" {
		return nil, errors.Wrap(ErrInvalidRequest, "control: 文件存储缺路径")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, errors.Wrap(err, "control: 创建存储目录失败")
	}
	return &FileStore{path: path}, nil
}

// Load 实现 Store。
func (s *FileStore) Load(ctx context.Context, sessionID string) (State, error) {
	if err := ctx.Err(); err != nil {
		return State{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	states, err := s.readLocked()
	if err != nil {
		return State{}, err
	}
	st, ok := states[sessionID]
	if !ok {
		return State{}, ErrNotFound
	}
	return cloneState(st), nil
}

// CAS 实现 Store。
func (s *FileStore) CAS(ctx context.Context, expectedVersion uint64, next State) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := validateNextState(expectedVersion, next); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	states, err := s.readLocked()
	if err != nil {
		return 0, err
	}
	current, exists := states[next.SessionID]
	switch {
	case expectedVersion == 0:
		if exists {
			return 0, errors.Wrap(ErrStale, "control: 控制状态已存在（创建条件不成立）")
		}
	case !exists:
		return 0, errors.Wrap(ErrStale, "control: 控制状态不存在（更新条件不成立）")
	case current.Version != expectedVersion:
		return 0, errors.Wrap(ErrStale, "control: 控制状态版本已变化（CAS 失败）")
	}
	states[next.SessionID] = cloneState(next)
	if err := s.writeLocked(states); err != nil {
		return 0, err
	}
	return next.Version, nil
}

// readLocked 读文件（调用方持锁）；文件不存在视为空表。
func (s *FileStore) readLocked() (map[string]State, error) {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return make(map[string]State), nil
		}
		return nil, errors.Wrap(err, "control: 读取控制状态文件失败")
	}
	if len(raw) == 0 {
		return make(map[string]State), nil
	}
	var states map[string]State
	if err := json.Unmarshal(raw, &states); err != nil {
		return nil, errors.Wrap(err, "control: 控制状态文件解析失败")
	}
	if states == nil {
		states = make(map[string]State)
	}
	return states, nil
}

// writeLocked 原子写文件（调用方持锁）。
func (s *FileStore) writeLocked(states map[string]State) error {
	raw, err := json.Marshal(states)
	if err != nil {
		return errors.Wrap(err, "control: 控制状态序列化失败")
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".control-*.tmp")
	if err != nil {
		return errors.Wrap(err, "control: 创建临时控制状态文件失败")
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return errors.Wrap(err, "control: 写临时控制状态文件失败")
	}
	if err := tmp.Close(); err != nil {
		return errors.Wrap(err, "control: 关闭临时控制状态文件失败")
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return errors.Wrap(err, "control: 原子替换控制状态文件失败")
	}
	return nil
}
