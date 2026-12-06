package s3store

import (
	"github.com/yi-nology/goagent-kernel/artifact"

	"github.com/yi-nology/goagent-runtime/artifactstore"
)

// 落盘记录（稳定 JSON 形状；不直接序列化 kernel 类型，避免字段名随上游漂移）。

type digestJSON struct {
	Algorithm string `json:"algorithm"`
	Value     string `json:"value"`
}

type refJSON struct {
	ID     string     `json:"id"`
	Digest digestJSON `json:"digest"`
}

type producerJSON struct {
	ExecutionID string `json:"execution_id"`
	AttemptID   uint64 `json:"attempt_id"`
}

type metaJSON struct {
	Kind  string `json:"kind,omitempty"`
	Title string `json:"title,omitempty"`
	MIME  string `json:"mime,omitempty"`
}

type record struct {
	ID       string       `json:"id"`
	Digest   digestJSON   `json:"digest"`
	Size     int64        `json:"size"`
	Meta     metaJSON     `json:"meta"`
	Producer producerJSON `json:"producer"`
	Inputs   []refJSON    `json:"inputs,omitempty"`
	Created  string       `json:"created"`
}

func (r record) ref() artifact.Ref {
	return artifact.Ref{ID: r.ID, Digest: artifact.Digest{Algorithm: r.Digest.Algorithm, Value: r.Digest.Value}}
}

func (r record) lineage() artifact.Lineage {
	inputs := make([]artifact.Ref, 0, len(r.Inputs))
	for _, in := range r.Inputs {
		inputs = append(inputs, artifact.Ref{ID: in.ID, Digest: artifact.Digest{Algorithm: in.Digest.Algorithm, Value: in.Digest.Value}})
	}
	return artifact.Lineage{
		Artifact: r.ref(),
		Producer: artifact.Producer{ExecutionID: r.Producer.ExecutionID, AttemptID: r.Producer.AttemptID},
		Inputs:   inputs,
	}
}

func refsToJSON(refs []artifact.Ref) []refJSON {
	if len(refs) == 0 {
		return nil
	}
	out := make([]refJSON, 0, len(refs))
	for _, ref := range refs {
		out = append(out, refJSON{
			ID:     ref.ID,
			Digest: digestJSON{Algorithm: ref.Digest.Algorithm, Value: ref.Digest.Value},
		})
	}
	return out
}

func sameRegistration(rec record, req artifactstore.PutRequest) bool {
	if rec.Producer.ExecutionID != req.Producer.ExecutionID || rec.Producer.AttemptID != req.Producer.AttemptID {
		return false
	}
	if len(rec.Inputs) != len(req.Inputs) {
		return false
	}
	want := make(map[string]bool, len(req.Inputs))
	for _, in := range req.Inputs {
		want[in.ID+"@"+in.Digest.String()] = true
	}
	for _, in := range rec.Inputs {
		key := in.ID + "@" + in.Digest.Algorithm + ":" + in.Digest.Value
		if !want[key] {
			return false
		}
	}
	return true
}
