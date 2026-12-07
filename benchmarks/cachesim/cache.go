package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// chunk is one Read of the upstream body and the time it arrived, relative to
// the start of the upstream request.
type chunk struct {
	OffsetNS int64  `json:"offset_ns"`
	Data     []byte `json:"data"`
}

// recording is a complete, successful upstream response with its timing.
type recording struct {
	Status         int         `json:"status"`
	Header         http.Header `json:"header"`
	HeaderOffsetNS int64       `json:"header_offset_ns"` // response headers arrived
	Chunks         []chunk     `json:"chunks"`
	DurationNS     int64       `json:"duration_ns"` // end of the body
}

// cache keeps recordings in memory and, if dir is set, as one JSON file per key.
type cache struct {
	dir string

	mu sync.RWMutex
	m  map[string]*recording
}

func newCache(dir string) (*cache, error) {
	c := &cache{dir: dir, m: map[string]*recording{}}
	if dir == "" {
		return c, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create cache dir: %w", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read cache dir: %w", err)
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		var rec recording
		if err := json.Unmarshal(b, &rec); err != nil {
			return nil, fmt.Errorf("parse %s: %w", name, err)
		}
		c.m[strings.TrimSuffix(name, ".json")] = &rec
	}
	return c, nil
}

func (c *cache) get(key string) *recording {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.m[key]
}

func (c *cache) len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.m)
}

// put stores rec unless the key is already recorded: the first recording wins.
func (c *cache) put(key string, rec *recording) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[key]; ok {
		return nil
	}
	if c.dir != "" {
		b, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		tmp, err := os.CreateTemp(c.dir, "tmp-*")
		if err != nil {
			return err
		}
		_, werr := tmp.Write(b)
		cerr := tmp.Close()
		if err := firstErr(werr, cerr); err != nil {
			os.Remove(tmp.Name())
			return err
		}
		if err := os.Rename(tmp.Name(), filepath.Join(c.dir, key+".json")); err != nil {
			os.Remove(tmp.Name())
			return err
		}
	}
	c.m[key] = rec
	return nil
}

func firstErr(errs ...error) error {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}

// cacheKey hashes method, path, query and the canonical body, so key order and
// whitespace of the JSON do not matter. A body that is not JSON is used as is.
func cacheKey(method, path, query string, body []byte) string {
	h := sha256.New()
	h.Write([]byte(method))
	h.Write([]byte{0})
	h.Write([]byte(path))
	h.Write([]byte{0})
	h.Write([]byte(query))
	h.Write([]byte{0})
	h.Write(canonicalJSON(body))
	return hex.EncodeToString(h.Sum(nil))
}

func canonicalJSON(body []byte) []byte {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber() // keep numbers exactly as sent
	var v any
	if err := dec.Decode(&v); err != nil {
		return body
	}
	if dec.More() { // trailing data: not a single JSON value
		return body
	}
	out, err := json.Marshal(v) // map keys are sorted
	if err != nil {
		return body
	}
	return out
}

// trajectoryKey is cacheKey for agent loops whose tool results are not
// reproducible (timestamps, rate-limited web services, build timings). The
// messages with role "tool" (and "function") are left out, everything else is
// part of the key. The assistant messages of the history are the recorded
// answers, so the key depends on where in the trajectory the request is, not on
// what the tools returned. A body without a messages array uses cacheKey.
func trajectoryKey(method, path, query string, body []byte) string {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v map[string]any
	if err := dec.Decode(&v); err != nil || dec.More() {
		return cacheKey(method, path, query, body)
	}
	msgs, ok := v["messages"].([]any)
	if !ok {
		return cacheKey(method, path, query, body)
	}
	kept := make([]any, 0, len(msgs))
	for _, m := range msgs {
		if mm, ok := m.(map[string]any); ok {
			if role, _ := mm["role"].(string); role == "tool" || role == "function" {
				continue
			}
		}
		kept = append(kept, m)
	}
	v["messages"] = kept
	out, err := json.Marshal(v)
	if err != nil {
		return cacheKey(method, path, query, body)
	}
	return cacheKey(method, path, query, out)
}
