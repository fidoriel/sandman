package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

func main() {
	if err := run(); err != nil {
		slog.Error("proxy stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := LoadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	target, err := url.Parse(cfg.TargetURL)
	if err != nil {
		return fmt.Errorf("parse TARGET_URL %q: %w", cfg.TargetURL, err)
	}
	proxy := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = target.Scheme
			req.URL.Host = target.Host
			req.Host = target.Host
		},
		FlushInterval: -1, // forward SSE chunks immediately
	}
	srv := &server{cfg: cfg, proxy: proxy}
	if cfg.Sleep {
		cs, err := newKubernetesClient()
		if err != nil {
			return fmt.Errorf("kubernetes client: %w", err)
		}
		srv.podFor = func(ctx context.Context, r *http.Request) (*corev1.Pod, error) {
			return findPodByIP(ctx, cs, r)
		}
		if cfg.Resize {
			srv.scale = &kubeScaler{cs: cs, poll: 250 * time.Millisecond}
		}
	}
	slog.Info("starting proxy", "listen", cfg.ListenAddr, "target", target.String(),
		"sleep", cfg.Sleep, "resize", cfg.Sleep && cfg.Resize, "sleep_delay", cfg.SleepDelay, "seed", cfg.Seed != nil)
	// No TCP keepalive: probes to a checkpointed pod would be dropped by the
	// shim and kill the connection after a couple of minutes of sleep.
	ln, err := (&net.ListenConfig{KeepAlive: -1}).Listen(context.Background(), "tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	if err := http.Serve(ln, srv); err != nil {
		return fmt.Errorf("serve HTTP: %w", err)
	}
	return nil
}

// server is the HTTP handler. podFor resolves the pod that sent a request; it
// is a field so tests can replace the Kubernetes lookup. scale is optional.
type server struct {
	cfg    Config
	proxy  http.Handler
	podFor func(ctx context.Context, r *http.Request) (*corev1.Pod, error)
	scale  scaler

	mu   sync.Mutex
	pods map[types.UID]*podState
}

// podState tracks pods whose requests sandman manages.
type podState struct {
	asleep bool
	idle   *time.Timer // lowers the requests after the linger time
}

func (s *server) markAsleep(pod *corev1.Pod) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pods == nil {
		s.pods = map[types.UID]*podState{}
	}
	st := s.pods[pod.UID]
	if st == nil {
		st = &podState{}
		s.pods[pod.UID] = st
	}
	st.asleep = true
	if st.idle != nil {
		st.idle.Stop()
		st.idle = nil
	}
}

// markAwake lowers the requests again after the linger time, unless the pod
// went to sleep again meanwhile.
func (s *server) markAwake(pod *corev1.Pod) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.pods[pod.UID]
	if st == nil {
		return
	}
	st.asleep = false
	if s.cfg.Linger <= 0 {
		return // requests stay at the wake-up level
	}
	st.idle = time.AfterFunc(s.cfg.Linger, func() {
		s.mu.Lock()
		asleep := st.asleep
		s.mu.Unlock()
		if asleep {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.scale.Idle(ctx, pod); err != nil {
			slog.Warn("lower requests of idle pod", "error", err, "pod", pod.Namespace+"/"+pod.Name)
		}
	})
}

// ServeHTTP proxies the request to the provider API. For generation requests the
// requesting pod's container is slept for the duration of the request and
// unslept once the final completion has been delivered (ServeHTTP returns
// after the last SSE chunk / end of the response).
func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !isGenerationRequest(r) || (!s.cfg.Sleep && s.cfg.Seed == nil) {
		s.proxy.ServeHTTP(w, r)
		return
	}
	// Take the whole request body before the pod goes to sleep. The pod is the
	// client: frozen while it is still sending the body, it could never finish,
	// the upstream would wait for the rest and the request would never end.
	body, err := io.ReadAll(r.Body)
	if err != nil {
		slog.Warn("read request body", "error", err, "remote", r.RemoteAddr)
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}
	if s.cfg.Seed != nil {
		body = withSeed(body, s.cfg.SeedField, *s.cfg.Seed)
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.TransferEncoding = nil
	r.Header.Del("Transfer-Encoding")
	if !s.cfg.Sleep {
		s.proxy.ServeHTTP(w, r)
		return
	}

	// The response is held back until the pod is awake, whatever the backend: a
	// sleeping pod reads nothing, so writing to it would block once its socket
	// buffer is full (frozen) or lose the data (checkpointed). The wake-up
	// waits for that write, so a blocked write would keep the pod asleep forever.
	held := newBufferedResponse()
	reqStart := time.Now()
	done := make(chan struct{})
	var aborted atomic.Bool
	upstream := func() {
		go func() {
			defer close(done)
			// ReverseProxy panics with ErrAbortHandler when the response cannot
			// be completed; net/http only recovers that in the handler's own
			// goroutine. Note it and abort the client connection from there.
			defer func() {
				if v := recover(); v != nil {
					if v != http.ErrAbortHandler {
						panic(v)
					}
					aborted.Store(true)
				}
			}()
			s.proxy.ServeHTTP(held, r)
		}()
	}
	deliver := func() {
		held.replay(w)
		if aborted.Load() {
			panic(http.ErrAbortHandler)
		}
	}

	// With a delay the request starts at once and the pod only sleeps if it is
	// still running when the delay is over.
	if s.cfg.SleepDelay > 0 {
		upstream()
		t := time.NewTimer(s.cfg.SleepDelay)
		select {
		case <-done:
			t.Stop()
			slog.Info("generation request", "remote", r.RemoteAddr, "path", r.URL.Path, "backend", "none",
				"sleep_ms", 0, "upstream_ms", time.Since(reqStart).Milliseconds(), "scale_up_ms", 0, "unsleep_ms", 0,
				"total_ms", time.Since(reqStart).Milliseconds())
			deliver()
			return
		case <-t.C:
		}
	}

	pod, err := s.podFor(r.Context(), r)
	if err == nil {
		var backend string
		start := time.Now()
		backend, err = s.control(r.Context(), pod, "sleep", 30*time.Second)
		if err == nil {
			s.sleepThrough(r, pod, backend, start, done, upstream)
			deliver()
			return
		}
		slog.Error("sleep pod", "error", err, "remote", r.RemoteAddr)
	} else {
		slog.Error("find pod", "error", err, "remote", r.RemoteAddr)
	}
	if s.cfg.SleepDelay > 0 {
		// The request is already running: deliver it without sleeping.
		<-done
		deliver()
		return
	}
	http.Error(w, "failed to sleep pod", http.StatusBadGateway)
}

// sleepThrough runs once the pod sleeps: it frees the pod's capacity (disk
// backend), lets the upstream request finish (starting it if it is not running
// yet) and wakes the pod. The caller then delivers the held response.
func (s *server) sleepThrough(r *http.Request, pod *corev1.Pod, backend string,
	start time.Time, done chan struct{}, upstream func()) {
	slept := time.Since(start)

	// With a backend that freed the memory, give the capacity back to the node
	// for the time the pod sleeps. The wake-up waits for it to be restored.
	wakeCtx := context.WithoutCancel(r.Context())
	var scaledDown chan struct{}
	if s.scale != nil && backend == backendDisk {
		s.markAsleep(pod)
		scaledDown = make(chan struct{})
		go func() {
			defer close(scaledDown)
			if err := s.scale.Down(wakeCtx, pod); err != nil {
				slog.Warn("scale down pod", "error", err, "pod", pod.Namespace+"/"+pod.Name)
			}
		}()
	}

	if s.cfg.SleepDelay <= 0 {
		upstream()
	}
	// Wake the pod once the request is over: after the final completion has
	// been delivered, or when the request dies (upstream error, client gone).
	// The client may already have hung up, so this must not depend on its context.
	<-done
	upstreamDur := time.Since(start) - slept
	var scaleUp time.Duration
	if scaledDown != nil {
		<-scaledDown
		t := time.Now()
		// Waits until the node has room for the pod. Only a request that can
		// never be granted (or an API failure) lets the pod wake without it.
		if err := s.scale.Up(wakeCtx, pod); err != nil {
			slog.Error("no capacity guarantee for waking pod, waking anyway", "error", err, "pod", pod.Namespace+"/"+pod.Name)
		}
		scaleUp = time.Since(t)
	}
	t := time.Now()
	if _, err := s.control(wakeCtx, pod, "unsleep", s.cfg.WakeTimeout); err != nil {
		slog.Error("unsleep pod", "error", err, "remote", r.RemoteAddr)
	}
	if scaledDown != nil {
		s.markAwake(pod)
	}
	slog.Info("generation request", "remote", r.RemoteAddr, "path", r.URL.Path, "backend", backend,
		"sleep_ms", slept.Milliseconds(),
		"upstream_ms", upstreamDur.Milliseconds(),
		"scale_up_ms", scaleUp.Milliseconds(),
		"unsleep_ms", time.Since(t).Milliseconds(),
		"total_ms", time.Since(start).Milliseconds())
}

// backendDisk is the shim backend that frees the pod's memory while it sleeps.
const backendDisk = "disk"

// control sends a command to the pod's shim and returns the backend it used.
func (s *server) control(ctx context.Context, pod *corev1.Pod, command string, timeout time.Duration) (string, error) {
	conn, err := openControlSocket(ctx, filepath.Join(s.cfg.ControlSocketDir, string(pod.UID)+".sock"))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	return sendCommand(conn, command, timeout)
}

// isGenerationRequest reports whether r is a POST to a generation endpoint:
// /v1/chat/completions, /v1/completions, /v1/responses, /v1/messages or /v1/generate.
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
