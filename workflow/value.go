package workflow

import (
	"bytes"
	"encoding/json"
	"strconv"

	"github.com/oekit/pkg/errors"
)

// ValueType 值的类型词表。
//
// 类型是**显式声明**的，不做隐式转换：Binding 声明 expected type 后，运行
// 时类型不符即判节点失败。这样「步骤输出 → 下游输入」的契约在装配期可读、
// 运行期可判——不会出现上游今天给字符串、明天给数字而下游静默吞掉。
type ValueType string

const (
	// TypeString 字符串。
	TypeString ValueType = "string"
	// TypeNumber 数字（JSON number，整数与小数同属一类）。
	TypeNumber ValueType = "number"
	// TypeBool 布尔。
	TypeBool ValueType = "bool"
	// TypeJSON 任意 JSON（对象/数组/null/...）。
	TypeJSON ValueType = "json"
)

// Valid 报告类型是否在词表内。
func (t ValueType) Valid() bool {
	switch t {
	case TypeString, TypeNumber, TypeBool, TypeJSON:
		return true
	}
	return false
}

// Value 一个类型化值。JSON 形态固定为 {"type": <类型>, "value": <原值>}，
// 因此同一值在快照里逐字稳定（map 键序由 encoding/json 排序保证）。
type Value struct {
	Type ValueType       `json:"type"`
	Raw  json.RawMessage `json:"value"`
}

// String 构造字符串值。
func String(s string) Value {
	raw, _ := json.Marshal(s) // string 的 Marshal 不会失败
	return Value{Type: TypeString, Raw: raw}
}

// Number 构造数字值。
func Number(f float64) Value {
	raw, _ := json.Marshal(f)
	return Value{Type: TypeNumber, Raw: raw}
}

// Int 构造整数数字值。
func Int(i int64) Value {
	return Value{Type: TypeNumber, Raw: json.RawMessage(strconv.FormatInt(i, 10))}
}

// Bool 构造布尔值。
func Bool(b bool) Value {
	raw, _ := json.Marshal(b)
	return Value{Type: TypeBool, Raw: raw}
}

// JSON 构造任意 JSON 值（对象/数组/null 等）。序列化失败是调用方的
// 编程错误，返回 error 而不是 panic。
func JSON(v any) (Value, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return Value{}, errors.Wrap(err, "值无法序列化为 JSON")
	}
	return Value{Type: TypeJSON, Raw: raw}, nil
}

// MustJSON 是 JSON 的装配期便捷形态：只用于常量/测试数据，失败即 panic
// （与 regexp.MustCompile 同款取舍）。
func MustJSON(v any) Value {
	val, err := JSON(v)
	if err != nil {
		panic(err)
	}
	return val
}

// Validate 校验类型的词表成员与 Raw 的 JSON 形态是否与声明类型一致。
func (v Value) Validate() error {
	if !v.Type.Valid() {
		return errors.Newf("值的类型不在词表内: %q", string(v.Type))
	}
	if len(bytes.TrimSpace(v.Raw)) == 0 {
		return errors.New("值缺少 JSON 内容")
	}
	if !json.Valid(v.Raw) {
		return errors.Newf("值的 JSON 内容非法: %s", string(v.Raw))
	}
	if v.Type == TypeJSON {
		return nil
	}
	var probe any
	if err := json.Unmarshal(v.Raw, &probe); err != nil {
		return errors.Wrap(err, "值反序列化失败")
	}
	switch v.Type {
	case TypeString:
		if _, ok := probe.(string); !ok {
			return errors.Newf("声明为 string 但内容是 %T", probe)
		}
	case TypeNumber:
		if _, ok := probe.(float64); !ok {
			return errors.Newf("声明为 number 但内容是 %T", probe)
		}
	case TypeBool:
		if _, ok := probe.(bool); !ok {
			return errors.Newf("声明为 bool 但内容是 %T", probe)
		}
	}
	return nil
}

// AsString 按字符串读取（类型不匹配即报错）。
func (v Value) AsString() (string, error) {
	if v.Type != TypeString {
		return "", errors.Newf("值类型是 %s，不能按 string 读取", v.Type)
	}
	var s string
	if err := json.Unmarshal(v.Raw, &s); err != nil {
		return "", errors.Wrap(err, "值反序列化为 string 失败")
	}
	return s, nil
}

// AsNumber 按数字读取。
func (v Value) AsNumber() (float64, error) {
	if v.Type != TypeNumber {
		return 0, errors.Newf("值类型是 %s，不能按 number 读取", v.Type)
	}
	var f float64
	if err := json.Unmarshal(v.Raw, &f); err != nil {
		return 0, errors.Wrap(err, "值反序列化为 number 失败")
	}
	return f, nil
}

// AsInt 按整数读取（小数被拒绝，不静默截断）。
func (v Value) AsInt() (int64, error) {
	if v.Type != TypeNumber {
		return 0, errors.Newf("值类型是 %s，不能按 number 读取", v.Type)
	}
	var n json.Number
	if err := json.Unmarshal(v.Raw, &n); err != nil {
		return 0, errors.Wrap(err, "值反序列化为 number 失败")
	}
	i, err := n.Int64()
	if err != nil {
		return 0, errors.Wrap(err, "值不是整数（不静默截断）")
	}
	return i, nil
}

// AsBool 按布尔读取。
func (v Value) AsBool() (bool, error) {
	if v.Type != TypeBool {
		return false, errors.Newf("值类型是 %s，不能按 bool 读取", v.Type)
	}
	var b bool
	if err := json.Unmarshal(v.Raw, &b); err != nil {
		return false, errors.Wrap(err, "值反序列化为 bool 失败")
	}
	return b, nil
}

// Decode 把值反序列化进 dst（任意类型；类型声明不参与判定——需要严格
// 类型时先用 AsString / AsInt 等）。
func (v Value) Decode(dst any) error {
	if err := json.Unmarshal(v.Raw, dst); err != nil {
		return errors.Wrap(err, "值反序列化失败")
	}
	return nil
}

// Values 一组命名值（节点输出 / 运行输入）。
type Values map[string]Value

// Clone 深拷贝（Raw 视为不可变，直接复用）。
func (v Values) Clone() Values {
	if v == nil {
		return nil
	}
	out := make(Values, len(v))
	for k, val := range v {
		out[k] = val
	}
	return out
}

// Merge 返回 v 与 other 的并集（other 覆盖同名键），不改动入参。
func (v Values) Merge(other Values) Values {
	out := make(Values, len(v)+len(other))
	for k, val := range v {
		out[k] = val
	}
	for k, val := range other {
		out[k] = val
	}
	return out
}

// Value 取一个命名值。
func (v Values) Value(name string) (Value, bool) {
	val, ok := v[name]
	return val, ok
}

// marshalValues 把 Values 序列化为稳定 JSON（nil 视作空对象）。
func marshalValues(v Values) ([]byte, error) {
	if v == nil {
		return []byte("{}"), nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, errors.Wrap(err, "值集合序列化失败")
	}
	return raw, nil
}

// unmarshalValues 反序列化并逐个校验值形态。
func unmarshalValues(raw []byte) (Values, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return Values{}, nil
	}
	var out Values
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, errors.Wrap(err, "值集合反序列化失败")
	}
	if out == nil {
		return Values{}, nil
	}
	for name, val := range out {
		if err := val.Validate(); err != nil {
			return nil, errors.Wrap(err, "值集合内的值非法", "field", name)
		}
	}
	return out, nil
}

// equalValues 比较两个值集合的稳定 JSON 形态。
func equalValues(a, b Values) (bool, error) {
	ra, err := marshalValues(a)
	if err != nil {
		return false, err
	}
	rb, err := marshalValues(b)
	if err != nil {
		return false, err
	}
	return bytes.Equal(ra, rb), nil
}

// validateValues 校验一组输出值（执行体返回值的装配期错误在这里 fail-fast，
// 而不是等到恢复时反序列化失败）。
func validateValues(v Values) error {
	for name, val := range v {
		if err := val.Validate(); err != nil {
			return errors.Wrap(err, "节点输出值非法", "field", name)
		}
	}
	return nil
}
