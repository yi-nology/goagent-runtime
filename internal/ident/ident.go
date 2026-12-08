// Package ident —— 身份串与环境变量键值判据的仓内单源（workspace 与 profile
// 曾各持一份逐字同形的 checkName；firstNonEmpty 在 runtime 与 control 各一份）。
// 判据写一次，哨兵与文案前缀由各包在包装层携带。
// 生命周期: Experimental（内部共享判据包，不对外导出）
package ident

import (
	"strings"
)

// CheckName 判一个身份串：非空、无首尾空白、不含换行/NUL（日志与资源标签
// 不能承载不可见字符）。返回的 error 文本不带包前缀，由调用方包装自己的
// 哨兵与前缀。
func CheckName(field, v string) error {
	switch {
	case strings.TrimSpace(v) == "":
		return &NameError{Field: field, Why: "为空"}
	case v != strings.TrimSpace(v):
		return &NameError{Field: field, Why: "含首尾空白"}
	case strings.ContainsAny(v, "\x00\n\r"):
		return &NameError{Field: field, Why: "含换行或 NUL"}
	}
	return nil
}

// NameError 身份串判据失败明细（field 与违规原因）。
type NameError struct {
	Field string
	Why   string
}

func (e *NameError) Error() string { return e.Field + " " + e.Why }

// FirstNonEmpty 返回第一个非空串（会话级覆盖优先的通用形态）。
func FirstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// CheckKVEntry 判一条环境变量声明是合法的 K=V：键非空且无首尾空白。
// 返回键与合法性；值不解释（可能是宿主误放的机密，不进日志）。
func CheckKVEntry(kv string) (key string, ok bool) {
	k, _, found := strings.Cut(kv, "=")
	if !found || strings.TrimSpace(k) == "" || k != strings.TrimSpace(k) {
		return "", false
	}
	return k, true
}
