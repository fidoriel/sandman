package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const tol = 60 * time.Millisecond

type upstream struct {
	*httptest.Server
	calls atomic.Int32
}

// newUpstream: /v1/chat/completions answers after 300ms ("answer"), or as an SSE
// stream with chunks at 0, 150 and 300ms when the body contains "stream":true.
// A body containing "fail" gets a 500. Everything else is answered at once.
func newUpstream(t *testing.T) *upstream {
	u := &upstream{}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.calls.Add(1)
		b, _ := io.ReadAll(r.Body)
		body := string(b)
		if !strings.HasSuffix(r.URL.Path, "/completions") {
			io.WriteString(w, "plain")
			return
		}
		if strings.Contains(body, "fail") {
			http.Error(w, "boom", 500)
			return
		}
		if strings.Contains(body, `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			f := w.(http.Flusher)
			for i, c := range []string{"data: one\n\n", "data: two\n\n", "data: [DONE]\n\n"} {
				if i > 0 {
					time.Sleep(150 * time.Millisecond)
				}
				io.WriteString(w, c)
				f.Flush()
			}
			return
		}
		time.Sleep(300 * time.Millisecond)
		io.WriteString(w, "answer")
	}))
	t.Cleanup(u.Close)
	return u
}

func newTestServer(t *testing.T, up *upstream, dir, mode string, scale float64) (*server, *httptest.Server) {
	t.Helper()
	target, _ := url.Parse(up.URL)
	s, err := newServer(config{Target: target, Dir: dir, Mode: mode, Scale: scale})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	return s, ts
}

type result struct {
	status int
	body   string
	cache  string
	dur    time.Duration
	first  time.Duration
}

func post(t *testing.T, base, path, body string) result {
	t.Helper()
	start := time.Now()
	resp, err := http.Post(base+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var res result
	res.status = resp.StatusCode
	res.cache = resp.Header.Get("X-Cache")
	buf := make([]byte, 4096)
	var sb strings.Builder
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if res.first == 0 {
				res.first = time.Since(start)
			}
			sb.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
	res.body = sb.String()
	res.dur = time.Since(start)
	return res
}

// waitStored waits for the recording to be stored: it happens right after the
// last byte went to the client, which may already have its whole answer.
func waitStored(t *testing.T, s *server, n int) {
	t.Helper()
	for i := 0; i < 200 && s.cache.len() < n; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if s.cache.len() < n {
		t.Fatalf("recording not stored (%d entries)", s.cache.len())
	}
}

func near(t *testing.T, name string, got, want time.Duration) {
	t.Helper()
	if got < want-tol || got > want+tol {
		t.Errorf("%s = %v, want %v ± %v", name, got, want, tol)
	}
}

func TestMissThenHitSameLatency(t *testing.T) {
	up := newUpstream(t)
	s, ts := newTestServer(t, up, "", modeAuto, 1)
	req := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	miss := post(t, ts.URL, "/v1/chat/completions", req)
	waitStored(t, s, 1)
	hit := post(t, ts.URL, "/v1/chat/completions", req)
	if miss.cache != "MISS" || hit.cache != "HIT" {
		t.Fatalf("X-Cache: %q then %q", miss.cache, hit.cache)
	}
	if miss.body != "answer" || hit.body != "answer" {
		t.Fatalf("bodies %q %q", miss.body, hit.body)
	}
	if up.calls.Load() != 1 {
		t.Fatalf("upstream called %d times", up.calls.Load())
	}
	near(t, "miss", miss.dur, 300*time.Millisecond)
	near(t, "hit", hit.dur, miss.dur)
	near(t, "hit ttfb", hit.first, miss.first)
}

func TestStreamTimingReplayed(t *testing.T) {
	up := newUpstream(t)
	s, ts := newTestServer(t, up, "", modeAuto, 1)
	req := `{"stream":true,"messages":[]}`
	miss := post(t, ts.URL, "/v1/chat/completions", req)
	waitStored(t, s, 1)
	hit := post(t, ts.URL, "/v1/chat/completions", req)
	if hit.cache != "HIT" || hit.body != miss.body {
		t.Fatalf("hit %q body %q, miss body %q", hit.cache, hit.body, miss.body)
	}
	if !strings.HasSuffix(hit.body, "data: [DONE]\n\n") {
		t.Fatalf("body %q", hit.body)
	}
	near(t, "miss", miss.dur, 300*time.Millisecond)
	near(t, "hit", hit.dur, miss.dur)
	near(t, "hit first chunk", hit.first, miss.first)
	if up.calls.Load() != 1 {
		t.Fatalf("upstream called %d times", up.calls.Load())
	}
}

func TestLatencyScale(t *testing.T) {
	up := newUpstream(t)
	dir := t.TempDir()
	s, ts := newTestServer(t, up, dir, modeAuto, 1)
	req := `{"x":1}`
	post(t, ts.URL, "/v1/chat/completions", req)
	waitStored(t, s, 1)
	_, fast := newTestServer(t, up, dir, modeReplay, 0)
	hit := post(t, fast.URL, "/v1/chat/completions", req)
	if hit.cache != "HIT" || hit.dur > 50*time.Millisecond {
		t.Fatalf("scale 0: %q after %v", hit.cache, hit.dur)
	}
	_, half := newTestServer(t, up, dir, modeReplay, 0.5)
	near(t, "scale 0.5", post(t, half.URL, "/v1/chat/completions", req).dur, 150*time.Millisecond)
}

func TestErrorsAreNotCached(t *testing.T) {
	up := newUpstream(t)
	s, ts := newTestServer(t, up, "", modeAuto, 1)
	for i := 0; i < 2; i++ {
		if r := post(t, ts.URL, "/v1/chat/completions", `{"p":"fail"}`); r.status != 500 || r.cache != "MISS" {
			t.Fatalf("got %d %q", r.status, r.cache)
		}
	}
	if up.calls.Load() != 2 || s.cache.len() != 0 {
		t.Fatalf("calls %d, entries %d", up.calls.Load(), s.cache.len())
	}
}

func TestAbortedClientIsNotCached(t *testing.T) {
	up := newUpstream(t)
	s, ts := newTestServer(t, up, "", modeAuto, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", ts.URL+"/v1/chat/completions", strings.NewReader(`{"a":1}`))
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("expected timeout")
	}
	time.Sleep(450 * time.Millisecond)
	if s.cache.len() != 0 {
		t.Fatal("aborted request was cached")
	}
}

func TestAbortDuringReplay(t *testing.T) {
	up := newUpstream(t)
	s, ts := newTestServer(t, up, "", modeAuto, 1)
	req := `{"a":2}`
	post(t, ts.URL, "/v1/chat/completions", req)
	waitStored(t, s, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, "POST", ts.URL+"/v1/chat/completions", strings.NewReader(req))
	if resp, err := http.DefaultClient.Do(r); err == nil {
		resp.Body.Close()
		t.Fatal("expected timeout")
	}
	time.Sleep(350 * time.Millisecond)
	if s.cache.len() != 1 || post(t, ts.URL, "/v1/chat/completions", req).cache != "HIT" {
		t.Fatal("cache broken after aborted replay")
	}
}

func TestKeyCanonicalization(t *testing.T) {
	a := cacheKey("POST", "/v1/chat/completions", "", []byte(`{"a":1,"b":{"x":[1,2],"y":"z"}}`))
	b := cacheKey("POST", "/v1/chat/completions", "", []byte("{ \"b\": {\"y\":\"z\", \"x\":[1,2]},\n \"a\": 1 }"))
	if a != b {
		t.Error("field order/whitespace changed the key")
	}
	for name, other := range map[string]string{
		"prompt": cacheKey("POST", "/v1/chat/completions", "", []byte(`{"a":2,"b":{"x":[1,2],"y":"z"}}`)),
		"seed":   cacheKey("POST", "/v1/chat/completions", "", []byte(`{"a":1,"seed":42,"b":{"x":[1,2],"y":"z"}}`)),
		"path":   cacheKey("POST", "/v1/completions", "", []byte(`{"a":1,"b":{"x":[1,2],"y":"z"}}`)),
		"query":  cacheKey("POST", "/v1/chat/completions", "q=1", []byte(`{"a":1,"b":{"x":[1,2],"y":"z"}}`)),
	} {
		if other == a {
			t.Errorf("%s did not change the key", name)
		}
	}
	if cacheKey("POST", "/p", "", []byte("not json")) == cacheKey("POST", "/p", "", []byte("not json!")) {
		t.Error("raw bodies collide")
	}
}

func TestPersistence(t *testing.T) {
	up := newUpstream(t)
	dir := t.TempDir()
	s, ts := newTestServer(t, up, dir, modeAuto, 1)
	req := `{"persist":true}`
	post(t, ts.URL, "/v1/chat/completions", req)
	waitStored(t, s, 1)
	_, ts2 := newTestServer(t, up, dir, modeAuto, 1)
	hit := post(t, ts2.URL, "/v1/chat/completions", req)
	if hit.cache != "HIT" || hit.body != "answer" || up.calls.Load() != 1 {
		t.Fatalf("%q %q calls=%d", hit.cache, hit.body, up.calls.Load())
	}
	near(t, "hit", hit.dur, 300*time.Millisecond)
}

func TestNonGenerationPassesThrough(t *testing.T) {
	up := newUpstream(t)
	s, ts := newTestServer(t, up, "", modeAuto, 1)
	for i := 0; i < 2; i++ {
		resp, err := http.Get(ts.URL + "/v1/models")
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if string(b) != "plain" {
			t.Fatalf("body %q", b)
		}
	}
	if up.calls.Load() != 2 || s.cache.len() != 0 {
		t.Fatalf("calls %d entries %d", up.calls.Load(), s.cache.len())
	}
}

func TestReplayModeMissIs504(t *testing.T) {
	up := newUpstream(t)
	_, ts := newTestServer(t, up, "", modeReplay, 1)
	r := post(t, ts.URL, "/v1/chat/completions", `{"new":1}`)
	if r.status != http.StatusGatewayTimeout || up.calls.Load() != 0 {
		t.Fatalf("status %d, upstream calls %d", r.status, up.calls.Load())
	}
}

func TestPassthroughModeNeverCaches(t *testing.T) {
	up := newUpstream(t)
	s, ts := newTestServer(t, up, "", modePassthrough, 1)
	post(t, ts.URL, "/v1/chat/completions", `{"z":1}`)
	post(t, ts.URL, "/v1/chat/completions", `{"z":1}`)
	if up.calls.Load() != 2 || s.cache.len() != 0 {
		t.Fatalf("calls %d entries %d", up.calls.Load(), s.cache.len())
	}
}

func TestEndsWithDone(t *testing.T) {
	c := func(s ...string) []chunk {
		var out []chunk
		for _, d := range s {
			out = append(out, chunk{Data: []byte(d)})
		}
		return out
	}
	for name, tc := range map[string]struct {
		in   []chunk
		want bool
	}{
		"done":         {c("data: {}\n\n", "data: [DONE]\n\n"), true},
		"split":        {c("data: [DO", "NE]\n\n"), true},
		"cut mid-body": {c("data: {}\n\n", "data: {\"a\":"), false},
		"json":         {c("{\"choices\":[]}"), false},
		"empty":        {nil, false},
	} {
		if got := endsWithDone(tc.in); got != tc.want {
			t.Errorf("%s: got %v want %v", name, got, tc.want)
		}
	}
}

func TestTrajectoryKey(t *testing.T) {
	msg := func(tool string, assistant string) []byte {
		return []byte(`{"model":"m","random_seed":42,"messages":[` +
			`{"role":"system","content":"s"},{"role":"user","content":"task"},` +
			`{"role":"assistant","content":"` + assistant + `","tool_calls":[{"id":"c1","function":{"name":"bash"}}]},` +
			`{"role":"tool","tool_call_id":"c1","content":"` + tool + `"}]}`)
	}
	key := func(b []byte) string { return trajectoryKey("POST", "/v1/chat/completions", "", b) }
	if key(msg("Nov 30 00:57", "a")) != key(msg("Nov 30 01:45", "a")) {
		t.Error("different tool results must give the same trajectory key")
	}
	if cacheKey("POST", "/v1/chat/completions", "", msg("Nov 30 00:57", "a")) == cacheKey("POST", "/v1/chat/completions", "", msg("Nov 30 01:45", "a")) {
		t.Error("the body key must still see the tool result")
	}
	if key(msg("x", "a")) == key(msg("x", "b")) {
		t.Error("a different assistant message must change the key")
	}
	other := []byte(`{"model":"other","random_seed":42,"messages":[{"role":"system","content":"s"},{"role":"user","content":"task"},` +
		`{"role":"assistant","content":"a","tool_calls":[{"id":"c1","function":{"name":"bash"}}]},{"role":"tool","tool_call_id":"c1","content":"x"}]}`)
	if key(msg("x", "a")) == key(other) {
		t.Error("a different model must change the key")
	}
	// the number of tool messages does not matter, the assistant history does
	if key(msg("x", "a")) != key([]byte(strings.Replace(string(msg("x", "a")), `{"role":"tool","tool_call_id":"c1","content":"x"}`, `{"role":"tool","tool_call_id":"c1","content":"x"},{"role":"tool","tool_call_id":"c2","content":"y"}`, 1))) {
		t.Error("extra tool messages must not change the key")
	}
	// no messages array / not JSON: same as cacheKey
	for _, b := range [][]byte{[]byte(`{"prompt":"p"}`), []byte(`not json`)} {
		if trajectoryKey("POST", "/v1/completions", "", b) != cacheKey("POST", "/v1/completions", "", b) {
			t.Errorf("%q must fall back to cacheKey", b)
		}
	}
}

func TestKeyModeServerReplaysDespiteChangedToolOutput(t *testing.T) {
	cfg := config{Mode: modeAuto, KeyMode: keyTrajectory, Scale: 0}
	var calls int
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Write([]byte(`{"ok":true}`))
	}))
	defer up.Close()
	cfg.Target, _ = url.Parse(up.URL)
	s, err := newServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	post := func(tool string) string {
		body := `{"messages":[{"role":"user","content":"t"},{"role":"assistant","content":"a"},{"role":"tool","content":"` + tool + `"}]}`
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
		return rec.Header().Get("X-Cache")
	}
	if got := post("one"); got != "MISS" {
		t.Fatalf("first request: X-Cache %q", got)
	}
	waitStored(t, s, 1)
	if got := post("two"); got != "HIT" || calls != 1 {
		t.Fatalf("changed tool output: X-Cache %q, upstream calls %d (want HIT, 1)", got, calls)
	}
}
