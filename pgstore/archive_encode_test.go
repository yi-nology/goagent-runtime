// archive_encode_test.go —— 归档载荷编码的纯函数用例（不连 PG，runtime#261）。
//
// 判据：标题 / 主键等外部文本含引号、反斜杠、换行、控制字符、非 ASCII 时，
// 归档载荷仍是合法 JSON 且字段逐字往返；字段形状（键集合）与旧版一致。
package pgstore

import (
	"encoding/json"
	"testing"
	"time"
)

// TestArchiveEncodeRowsEscapeJSON 归档载荷必须转义（runtime#261）：手工拼
// JSON 时含引号 / 反斜杠 / 换行的标题会产出非法 JSON，归档桶与墓碑都不可解析。
func TestArchiveEncodeRowsEscapeJSON(t *testing.T) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	wantAt := "2026-12-31T00:00:00Z"

	titles := []string{
		`fix "login" bug\path`,
		"line1\nline2\tend\r",
		"控制字符\x00\x1f\x08与中文标题",
		"<b>a&b</b>",
	}
	for _, title := range titles {
		row := taskRow{
			id:        `task-"1"`,
			title:     title,
			state:     "done",
			runID:     `run\1`,
			seq:       3,
			updatedAt: now,
		}
		raw := encodeTaskRow(row)
		if !json.Valid(raw) {
			t.Fatalf("encodeTaskRow 产出非法 JSON（title=%q）: %s", title, raw)
		}
		var got struct {
			ID        string `json:"id"`
			Title     string `json:"title"`
			State     string `json:"state"`
			RunID     string `json:"run_id"`
			Seq       int64  `json:"seq"`
			UpdatedAt string `json:"updated_at"`
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("解归档载荷失败（title=%q）: %v", title, err)
		}
		if got.ID != row.id || got.Title != title || got.State != row.state ||
			got.RunID != row.runID || got.Seq != row.seq || got.UpdatedAt != wantAt {
			t.Fatalf("归档载荷字段未逐字往返（title=%q）: %+v", title, got)
		}
		// 形状与旧版一致：6 个字段，不多不少。
		var shape map[string]json.RawMessage
		if err := json.Unmarshal(raw, &shape); err != nil {
			t.Fatalf("解归档载荷形状失败: %v", err)
		}
		if len(shape) != 6 {
			t.Fatalf("任务归档载荷字段数 = %d，want 6: %s", len(shape), raw)
		}
	}

	runIDs := []string{`run-"x"`, "run\\y\nz", "运行-1"}
	for _, runID := range runIDs {
		row := snapshotRow{runID: runID, seq: 1, status: "succeeded", updatedAt: now}
		raw := encodeSnapshotRow(row)
		if !json.Valid(raw) {
			t.Fatalf("encodeSnapshotRow 产出非法 JSON（run_id=%q）: %s", runID, raw)
		}
		var got struct {
			RunID     string `json:"run_id"`
			Seq       int64  `json:"seq"`
			Status    string `json:"status"`
			UpdatedAt string `json:"updated_at"`
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("解归档载荷失败（run_id=%q）: %v", runID, err)
		}
		if got.RunID != runID || got.Seq != 1 || got.Status != "succeeded" || got.UpdatedAt != wantAt {
			t.Fatalf("快照归档载荷字段未逐字往返（run_id=%q）: %+v", runID, got)
		}
	}
}
