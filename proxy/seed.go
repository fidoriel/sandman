package main

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// withSeed returns body with the sampling seed set to seed under field, for
// reproducible benchmark runs. A seed the client set itself is kept, and a
// body that is not a JSON object is returned unchanged.
func withSeed(body []byte, field string, seed int64) []byte {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return body
	}
	if v, ok := obj[field]; ok && !bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
		return body
	}
	obj[field] = json.RawMessage(strconv.FormatInt(seed, 10))
	out, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return out
}
