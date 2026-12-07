// cachesim is a caching proxy for benchmarks. It sits between the sandman proxy
// and a real OpenAI-compatible API: the first time a generation request is seen
// it is forwarded and recorded, every later identical request is answered from
// the recording with the same timing (time to first byte, chunk spacing, total
// duration), so a replayed agent trajectory takes as long as the original.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	keyBody       = "body"       // the whole request
	keyTrajectory = "trajectory" // without the tool results of the messages
)

const (
	modeAuto        = "auto"        // hit: replay, miss: forward and record
	modeReplay      = "replay"      // hit: replay, miss: 504 (never touches the upstream)
	modePassthrough = "passthrough" // no cache at all
)

type config struct {
	Listen string
	Target *url.URL
	Dir    string // empty: memory only
	Mode   string
	Scale  float64 // multiplies the simulated latency
	// KeyMode: "body" keys on the whole request, "trajectory" ignores the
	// tool results in the messages (see trajectoryKey).
	KeyMode string
}

func loadConfig() (config, error) {
	cfg := config{
		Listen:  envOr("LISTEN_ADDR", ":8001"),
		Dir:     envOr("CACHE_DIR", "/cache"),
		Mode:    envOr("CACHE_MODE", modeAuto),
		Scale:   1,
		KeyMode: envOr("KEY_MODE", keyBody),
	}
	raw := os.Getenv("TARGET_URL")
	if raw == "" {
		return cfg, errors.New("TARGET_URL is required")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return cfg, fmt.Errorf("invalid TARGET_URL %q", raw)
	}
	cfg.Target = u
	switch cfg.Mode {
	case modeAuto, modeReplay, modePassthrough:
	default:
		return cfg, fmt.Errorf("invalid CACHE_MODE %q", cfg.Mode)
	}
	if cfg.KeyMode != keyBody && cfg.KeyMode != keyTrajectory {
		return cfg, fmt.Errorf("invalid KEY_MODE %q", cfg.KeyMode)
	}
	if s := os.Getenv("LATENCY_SCALE"); s != "" {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || f < 0 {
			return cfg, fmt.Errorf("invalid LATENCY_SCALE %q", s)
		}
		cfg.Scale = f
	}
	return cfg, nil
}

func envOr(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return v
	}
	return def
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		slog.Error("config", "error", err)
		os.Exit(1)
	}
	s, err := newServer(cfg)
	if err != nil {
		slog.Error("start", "error", err)
		os.Exit(1)
	}
	slog.Info("starting cachesim", "listen", cfg.Listen, "target", cfg.Target.String(),
		"mode", cfg.Mode, "key", cfg.KeyMode, "dir", cfg.Dir, "scale", cfg.Scale, "entries", s.cache.len())
	if err := http.ListenAndServe(cfg.Listen, s); err != nil {
		slog.Error("serve", "error", err)
		os.Exit(1)
	}
}

type server struct {
	cfg    config
	cache  *cache
	client *http.Client
	pass   http.Handler
}

func newServer(cfg config) (*server, error) {
	c, err := newCache(cfg.Dir)
	if err != nil {
		return nil, err
	}
	target := cfg.Target
	return &server{
		cfg:   cfg,
		cache: c,
		// No overall timeout: generations can take minutes. Redirects are the
		// client's business, not ours.
		client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		pass: &httputil.ReverseProxy{
			Director: func(req *http.Request) {
				req.URL.Scheme = target.Scheme
				req.URL.Host = target.Host
				req.URL.Path = joinPath(target.Path, req.URL.Path)
				req.Host = target.Host
			},
			FlushInterval: -1,
		},
	}, nil
}

func joinPath(base, p string) string {
	return strings.TrimSuffix(base, "/") + p
}

// isGenerationRequest mirrors the sandman proxy: a POST to a generation endpoint.
func isGenerationRequest(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	p := strings.TrimSuffix(r.URL.Path, "/")
	for _, suffix := range []string{"/completions", "/responses", "/messages", "/generate"} {
		if strings.HasSuffix(p, suffix) {
			return true
		}
	}
	return false
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !isGenerationRequest(r) || s.cfg.Mode == modePassthrough {
		s.pass.ServeHTTP(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}
	keyFn := cacheKey
	if s.cfg.KeyMode == keyTrajectory {
		keyFn = trajectoryKey
	}
	key := keyFn(r.Method, r.URL.Path, r.URL.RawQuery, body)
	if rec := s.cache.get(key); rec != nil {
		s.replay(w, r, key, rec)
		return
	}
	if s.cfg.Mode == modeReplay {
		slog.Warn("cache miss in replay mode", "key", key[:12], "path", r.URL.Path)
		w.Header().Set("X-Cache", "MISS")
		http.Error(w, "cachesim: no recording for this request (replay mode)", http.StatusGatewayTimeout)
		return
	}
	s.forward(w, r, key, body)
}

// hopByHop headers must not be copied between connections.
var hopByHop = map[string]bool{
	"Connection": true, "Proxy-Connection": true, "Keep-Alive": true,
	"Proxy-Authenticate": true, "Proxy-Authorization": true, "Te": true,
	"Trailer": true, "Transfer-Encoding": true, "Upgrade": true,
}

func copyHeader(dst, src http.Header) {
	for k, vs := range src {
		if hopByHop[http.CanonicalHeaderKey(k)] {
			continue
		}
		for _, v := range vs {
			dst.Add(k, v)
		}
	}
}

// forward sends the request upstream, streams the answer to the client and
// records it. Only a complete 2xx answer that reached the client is stored.
func (s *server) forward(w http.ResponseWriter, r *http.Request, key string, body []byte) {
	u := *s.cfg.Target
	u.Path = joinPath(s.cfg.Target.Path, r.URL.Path)
	u.RawPath = ""
	u.RawQuery = r.URL.RawQuery
	req, err := http.NewRequestWithContext(r.Context(), r.Method, u.String(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	copyHeader(req.Header, r.Header)
	// Without Accept-Encoding the transport hands us the body as the server
	// sent it, uncompressed, which is what we record and replay.
	req.Header.Del("Accept-Encoding")
	req.Header.Del("Content-Length")
	req.Host = s.cfg.Target.Host

	start := time.Now()
	resp, err := s.client.Do(req)
	if err != nil {
		slog.Error("upstream request", "error", err, "key", key[:12])
		http.Error(w, "upstream error: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	rec := &recording{
		Status:         resp.StatusCode,
		Header:         http.Header{},
		HeaderOffsetNS: int64(time.Since(start)),
	}
	copyHeader(rec.Header, resp.Header)
	copyHeader(w.Header(), resp.Header)
	w.Header().Set("X-Cache", "MISS")
	w.WriteHeader(resp.StatusCode)
	flush(w)

	complete := true // body fully read and delivered
	buf := make([]byte, 32*1024)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			data := append([]byte(nil), buf[:n]...)
			rec.Chunks = append(rec.Chunks, chunk{OffsetNS: int64(time.Since(start)), Data: data})
			if _, werr := w.Write(data); werr != nil {
				complete = false
				break
			}
			flush(w)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			complete = false
			break
		}
	}
	rec.DurationNS = int64(time.Since(start))
	// Clients such as Vibe hang up as soon as they have read "data: [DONE]", which
	// can be before we see the end of the upstream body. The answer is complete
	// then: everything up to the marker was received and delivered.
	sawDone := endsWithDone(rec.Chunks)
	ok := (complete && r.Context().Err() == nil || sawDone) && resp.StatusCode >= 200 && resp.StatusCode < 300
	if !ok {
		slog.Warn("recording not stored", "key", key[:12], "complete", complete, "client_ctx", r.Context().Err(), "status", resp.StatusCode)
	}
	if ok {
		if err := s.cache.put(key, rec); err != nil {
			slog.Error("store recording", "error", err, "key", key[:12])
			ok = false
		}
	}
	slog.Info("generation request", "result", "miss", "key", key[:12], "path", r.URL.Path,
		"status", resp.StatusCode, "duration_ms", time.Duration(rec.DurationNS).Milliseconds(), "stored", ok)
}

// replay answers from rec with the recorded timing, scaled by LATENCY_SCALE.
func (s *server) replay(w http.ResponseWriter, r *http.Request, key string, rec *recording) {
	start := time.Now()
	wait := func(offsetNS int64) bool {
		d := time.Until(start.Add(time.Duration(float64(offsetNS) * s.cfg.Scale)))
		if d <= 0 {
			return r.Context().Err() == nil
		}
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return true
		case <-r.Context().Done():
			return false
		}
	}
	finish := func(delivered bool) {
		slog.Info("generation request", "result", "hit", "key", key[:12], "path", r.URL.Path,
			"status", rec.Status, "duration_ms", time.Since(start).Milliseconds(),
			"recorded_ms", time.Duration(rec.DurationNS).Milliseconds(), "delivered", delivered)
	}

	if !wait(rec.HeaderOffsetNS) {
		finish(false)
		return
	}
	copyHeader(w.Header(), rec.Header)
	w.Header().Set("X-Cache", "HIT")
	w.WriteHeader(rec.Status)
	flush(w)
	for _, c := range rec.Chunks {
		if !wait(c.OffsetNS) {
			finish(false)
			return
		}
		if _, err := w.Write(c.Data); err != nil {
			finish(false)
			return
		}
		flush(w)
	}
	// The original ended some time after its last chunk (e.g. a closing event).
	finish(wait(rec.DurationNS))
}

func flush(w http.ResponseWriter) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

// endsWithDone reports whether the recorded body ends with the SSE terminator
// "data: [DONE]" (ignoring trailing whitespace).
func endsWithDone(chunks []chunk) bool {
	var tail []byte
	for i := len(chunks) - 1; i >= 0 && len(tail) < 64; i-- {
		tail = append(append([]byte(nil), chunks[i].Data...), tail...)
	}
	return bytes.HasSuffix(bytes.TrimRight(tail, " \r\n\t"), []byte("data: [DONE]"))
}
