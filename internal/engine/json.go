package engine

import "encoding/json"

// jsonUnmarshal 包装 json.Unmarshal，避免在 executor.go 顶部暴露 encoding/json
func jsonUnmarshal(s string, v interface{}) error {
	return json.Unmarshal([]byte(s), v)
}
