// Package artifactstore —— 产物存储 SPI（Runtime 装配层，R-04 / runtime#83）。
//
// 生命周期: Experimental（v0.12.0 定级）——本包仍会改、删、拆；定级理由见
// api-lifecycle.yaml。
//
// # 定位：判据是 kernel 的，落库形态在这里选
//
// goagent-kernel 的 `artifact` 包只给**契约与判据**（Digest / Ref /
// WorkspaceRevision / Manifest / Lineage / RegisteredEvent），明确不存内容。
// 本包定义「存储必须兑现什么」，适配器（本地文件系统、对象存储）负责落库；
// 契约类型全部复用 kernel，不另起一套字段名。
//
// # 三条不变量（所有适配器都必须兑现）
//
//  1. **不可变引用**：同一 ID 一旦写入摘要，后续写入不同内容必须拒绝
//     （`ErrImmutable`），需要新版本时铸造新 ID；同一内容重复写入是幂等重放。
//  2. **读前校验**：`Get` 必须在返回内容前校验摘要；不匹配返回
//     `artifact.ErrDigestMismatch`，不把损坏/被覆盖的内容交给消费方。
//  3. **陈旧拒收**：引用带摘要；同一 ID 的旧摘要（`artifact.ErrStaleRef`）
//     与不存在的产物（`ErrNotFound`）必须可判，不静默放行。
//
// 血缘（生产者 + 输入引用）随写入登记，可双向查询：从产物查输入，或从输入
// 查直接下游。
//
// # 边界
//
//   - 不定义业务 `kind`（报告/日志/脚本由宿主给定，原样携带）；
//   - 不做生命周期/TTL（**什么时候**回收由宿主策略驱动）；本包只给
//     **回收判据**（血缘感知的可回收判定，见 gc.go）与墓碑接口——判据归
//     本包，时机与归档桶归宿主；
//   - 不发布事件：`Stat.Event` 产出 kernel `artifact.RegisteredEvent` 载荷，
//     发布仍走宿主已有的 `eventbus`（存储不依赖事件总线）。
package artifactstore

import (
	"context"
	"io"
	"strings"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
)

// EventType 产物登记事件的类型名（`artifact_registered`）。
//
// 存储不发布事件：宿主用 `Stat.Event(seq)` 构造载荷、以本类型发布到
// eventbus；Trace 按同一常量投影产物节点。
const EventType = "artifact_registered"

var (
	// ErrNotFound 产物不存在（或已被回收）。
	ErrNotFound = errors.New("artifactstore: 产物不存在")
	// ErrImmutable 同一 ID 已有不同摘要的内容（拒绝覆盖写）。
	ErrImmutable = errors.New("artifactstore: 产物已存在且摘要不同（不可覆盖）")
	// ErrInvalidID 产物 ID 为空（没有身份就没有不可变引用）。
	ErrInvalidID = errors.New("artifactstore: 产物 ID 为空")
	// ErrMetadataConflict 同一 ID 同一内容，但登记的生产者/输入/元数据不同。
	// 内容相同不等于「同一次登记」——静默取一份会让血缘依赖写入顺序。
	ErrMetadataConflict = errors.New("artifactstore: 同一产物的登记信息不一致")
)

// Meta 产物的可观测元数据（不参与摘要，不改变产物身份）。
type Meta struct {
	// Kind 产物种类（宿主词形）。
	Kind string
	// Title 人读标题。
	Title string
	// MIME 媒体类型。
	MIME string
}

// PutRequest 一次写入的完整意图。
type PutRequest struct {
	// ID 产物身份（由调用方/存储侧铸造；同一 ID 只允许一个摘要）。
	ID string
	// Meta 可观测元数据。
	Meta Meta
	// Producer 生产者（执行 + 尝试）；必填。
	Producer artifact.Producer
	// Inputs 输入产物引用（可为空——根产物没有输入）；重复输入拒收。
	Inputs []artifact.Ref
}

// Validate 判写入意图是否自洽（在读内容之前就能判的都在这里）。
func (r PutRequest) Validate() error {
	if strings.TrimSpace(r.ID) == "" {
		return ErrInvalidID
	}
	if err := r.Producer.Validate(); err != nil {
		return err
	}
	seen := make(map[string]bool, len(r.Inputs))
	for _, in := range r.Inputs {
		if err := in.Validate(); err != nil {
			return errors.Wrap(err, "artifactstore: 输入引用")
		}
		key := in.ID + "@" + in.Digest.String()
		if seen[key] {
			return errors.Newf("artifactstore: 输入产物 %s 重复登记", in.ID)
		}
		seen[key] = true
	}
	return nil
}

// Stat 是一次已登记产物的完整视图。
type Stat struct {
	// Ref 不可变引用（ID + 摘要）。
	Ref artifact.Ref
	// Meta 写入时登记的元数据。
	Meta Meta
	// Size 内容字节数。
	Size int64
	// Manifest 单条目清单（条目路径固定为 "content"，摘要与 Ref 一致）。
	Manifest artifact.Manifest
	// Lineage 生产者与输入引用。
	Lineage artifact.Lineage
}

// Event 用 Stat 构造 kernel `artifact_registered` 事件载荷。
//
// 存储**不发布事件**：发布走宿主已有的 eventbus（本包不 import 事件总线）。
// seq 是宿主时间线序号，由发布方给定。
func (s Stat) Event(seq int64) (artifact.RegisteredEvent, error) {
	return artifact.NewRegisteredEvent(s.Ref, s.Meta.Kind, s.Meta.Title, seq, s.Meta.MIME, s.Size)
}

// Store 是产物存储的 SPI。
//
// 实现方必须保证：同一 ID 的写入要么幂等（同内容），要么显式拒绝（异内容）；
// Get 在返回内容前校验摘要。跨进程/跨副本的原子性由实现方负责（本包只给
// 契约与判据）。
type Store interface {
	// Put 读取内容、计算摘要并登记，返回不可变引用。
	//
	// 同一 ID 已存在时：摘要相同且登记信息一致 ⇒ 幂等返回既有引用；
	// 摘要不同 ⇒ `ErrImmutable`；摘要相同但生产者/输入/元数据不同 ⇒
	// `ErrMetadataConflict`。
	Put(ctx context.Context, req PutRequest, content io.Reader) (artifact.Ref, error)

	// Get 读取内容；返回前校验摘要，不匹配返回 `artifact.ErrDigestMismatch`。
	// 引用不存在返回 `ErrNotFound`；同一 ID 的旧摘要返回 `artifact.ErrStaleRef`。
	Get(ctx context.Context, ref artifact.Ref) (io.ReadCloser, error)

	// Stat 返回引用对应的清单、元数据与血缘（同样做存在性与陈旧校验）。
	Stat(ctx context.Context, ref artifact.Ref) (Stat, error)

	// List 返回指定生产者登记的全部产物（按 ID 排序）。
	List(ctx context.Context, producer artifact.Producer) ([]artifact.Ref, error)

	// Lineage 返回产物血缘（生产者 + 输入引用）。
	Lineage(ctx context.Context, ref artifact.Ref) (artifact.Lineage, error)

	// Derived 返回**直接**以 input 为输入的产物引用（按 ID 排序）；
	// 没有下游时返回空切片，不返回错误。
	Derived(ctx context.Context, input artifact.Ref) ([]artifact.Ref, error)
}
