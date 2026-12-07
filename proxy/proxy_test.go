package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var fakeBackend = "disk"

func fakeBackendOverride(b string, f func()) {
	old := fakeBackend
	fakeBackend = b
	defer func() { fakeBackend = old }()
	f()
}

func testPod(uid string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: "default", UID: types.UID(uid)}}
}

// fakeScaler records its calls in the shared timeline.
type fakeScaler struct {
	tl      *timeline
	downErr error
	upErr   error
	upGate  chan struct{} // if set, Up blocks until it is closed
}

func (f *fakeScaler) Down(context.Context, *corev1.Pod) error {
	f.tl.add("scale-down")
	return f.downErr
}
func (f *fakeScaler) Up(context.Context, *corev1.Pod) error {
	if f.upGate != nil {
		<-f.upGate // the node is full until the test makes room
	}
	f.tl.add("scale-up")
	return f.upErr
}

func (f *fakeScaler) Idle(context.Context, *corev1.Pod) error { f.tl.add("scale-idle"); return nil }

// event is one entry in the shared timeline of control commands and upstream
// activity, used to assert ordering.
type timeline struct {
	mu     sync.Mutex
	events []string
}

func (t *timeline) add(e string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.events = append(t.events, e)
}

func (t *timeline) get() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.events...)
}

func (t *timeline) waitFor(n int) []string {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if ev := t.get(); len(ev) >= n {
			return ev
		}
		time.Sleep(5 * time.Millisecond)
	}
	return t.get()
}

// fakeShim listens on <dir>/<uid>.sock and records every command line.
func fakeShim(t *testing.T, dir, uid string, tl *timeline) {
	t.Helper()
	l, err := net.Listen("unix", filepath.Join(dir, uid+".sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				line, _ := bufio.NewReader(c).ReadString('\n')
				tl.add(strings.TrimSpace(line))
				io.WriteString(c, "ok backend="+fakeBackend+"\n")
			}()
		}
	}()
}

// setup starts a fake shim, the proxy and the given upstream handler.
func setup(t *testing.T, tl *timeline, upstream http.HandlerFunc) *httptest.Server {
	t.Helper()
	return setupWith(t, tl, nil, upstream)
}

// setupWith is setup with a hook to change the proxy's config.
func setupWith(t *testing.T, tl *timeline, cfg func(*Config), upstream http.HandlerFunc) *httptest.Server {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "sm")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	fakeShim(t, dir, "pod-uid", tl)

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tl.add("upstream " + r.Method + " " + r.URL.Path)
		upstream(w, r)
	}))
	t.Cleanup(up.Close)
	target, _ := url.Parse(up.URL)

	srv := &server{
		cfg: Config{ControlSocketDir: dir, Sleep: true},
		proxy: &httputil.ReverseProxy{
			Director: func(req *http.Request) {
				req.URL.Scheme = target.Scheme
				req.URL.Host = target.Host
				req.Host = target.Host
			},
			FlushInterval: -1,
		},
		podFor: func(context.Context, *http.Request) (*corev1.Pod, error) { return testPod("pod-uid"), nil },
	}
	if cfg != nil {
		cfg(&srv.cfg)
	}
	ps := httptest.NewServer(srv)
	t.Cleanup(ps.Close)
	return ps
}

func TestNonStreamingSleepsAroundRequest(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"choices":[]}`)
	})
	resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":false}`))
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	want := []string{"sleep", "upstream POST /v1/chat/completions", "unsleep"}
	if got := tl.waitFor(len(want)); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("timeline = %v, want %v", got, want)
	}
}

func TestStreamingUnsleepsAfterDone(t *testing.T) {
	// A sleeping pod cannot read, so a stream is held back until it is over:
	// the pod wakes first, then the whole stream is delivered.
	for _, backend := range []string{"freeze", "disk"} {
		t.Run(backend, func(t *testing.T) {
			fakeBackendOverride(backend, func() {
				tl := &timeline{}
				release := make(chan struct{})
				ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, "data: {\"x\":1}\n\n")
					w.(http.Flusher).Flush()
					<-release
					io.WriteString(w, "data: [DONE]\n\n")
				})
				type result struct {
					body string
					err  error
				}
				done := make(chan result, 1)
				go func() {
					resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":true}`))
					if err != nil {
						done <- result{err: err}
						return
					}
					defer resp.Body.Close()
					b, err := io.ReadAll(resp.Body)
					done <- result{string(b), err}
				}()

				// While the generation runs the pod sleeps and nothing reaches it.
				select {
				case r := <-done:
					t.Fatalf("response delivered mid-stream: %q", r.body)
				case <-time.After(150 * time.Millisecond):
				}
				if got := tl.get(); fmt.Sprint(got) != "[sleep upstream POST /v1/chat/completions]" {
					t.Fatalf("mid-stream timeline = %v", got)
				}
				close(release)
				r := <-done
				if r.err != nil {
					t.Fatal(r.err)
				}
				if got := tl.waitFor(3); got[len(got)-1] != "unsleep" {
					t.Fatalf("timeline = %v, want unsleep last", got)
				}
				if !strings.Contains(r.body, "[DONE]") || !strings.Contains(r.body, `{"x":1}`) {
					t.Fatalf("body = %q", r.body)
				}
			})
		})
	}
}

// A sleeping pod must not be needed to finish the request: a response larger
// than any socket buffer used to block the proxy while it wrote to the frozen
// pod, and the pod was never woken. The pod is woken before delivery starts.
func TestLargeResponseDoesNotNeedTheSleepingPod(t *testing.T) {
	for _, backend := range []string{"freeze", "disk"} {
		t.Run(backend, func(t *testing.T) {
			fakeBackendOverride(backend, func() {
				tl := &timeline{}
				chunk := strings.Repeat("x", 64<<10)
				ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {
					for i := 0; i < 128; i++ { // 8 MiB
						io.WriteString(w, chunk)
						w.(http.Flusher).Flush()
					}
				})
				// the client reads nothing until its headers arrive, like a frozen pod
				resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":true}`))
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				got := tl.get()
				if got[len(got)-1] != "unsleep" {
					t.Fatalf("pod not awake when the response starts: %v", got)
				}
				n, _ := io.Copy(io.Discard, resp.Body)
				if n != 128*int64(len(chunk)) {
					t.Fatalf("received %d bytes", n)
				}
			})
		})
	}
}

func TestNonGenerationRequestsDoNotSleep(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") })
	for _, c := range []struct{ method, path string }{
		{"GET", "/v1/models"},
		{"GET", "/v1/chat/completions"},
	} {
		req, _ := http.NewRequest(c.method, ps.URL+c.path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	for _, e := range tl.get() {
		if e == "sleep" || e == "unsleep" {
			t.Fatalf("unexpected %q in %v", e, tl.get())
		}
	}
}

func TestUnsleepWhenClientAborts(t *testing.T) {
	tl := &timeline{}
	started := make(chan struct{})
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {}\n\n")
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		// The response is held back, so the client is still waiting for headers
		// when it gives up.
		req, _ := http.NewRequestWithContext(ctx, "POST", ps.URL+"/v1/chat/completions", strings.NewReader(`{"stream":true}`))
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	<-started
	cancel()

	got := tl.waitFor(3)
	if got[len(got)-1] != "unsleep" {
		t.Fatalf("timeline = %v, want unsleep after client abort", got)
	}
}

func TestSleepFailureReturns502AndSkipsUpstream(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {})
	// Replace the pod resolver with one pointing at a pod without a socket.
	ps.Config.Handler.(*server).podFor = func(context.Context, *http.Request) (*corev1.Pod, error) { return testPod("missing"), nil }

	resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	for _, e := range tl.get() {
		if strings.HasPrefix(e, "upstream") {
			t.Fatalf("request reached upstream despite failed sleep: %v", tl.get())
		}
	}
}

func TestSleepDisabledPassesThrough(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") })
	ps.Config.Handler.(*server).cfg.Sleep = false
	resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	for _, e := range tl.get() {
		if e == "sleep" || e == "unsleep" {
			t.Fatalf("sleep with SANDMAN_SLEEP=false: %v", tl.get())
		}
	}
}

func TestResizeAroundSleep(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
		io.WriteString(w, "{}")
	})
	ps.Config.Handler.(*server).scale = &fakeScaler{tl: tl}
	resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	got := tl.waitFor(5)
	idx := func(e string) int {
		for i, x := range got {
			if x == e {
				return i
			}
		}
		return -1
	}
	// shrink after the sleep, restore before the wake-up
	if !(idx("sleep") >= 0 && idx("sleep") < idx("scale-down") && idx("scale-down") < idx("scale-up") && idx("scale-up") < idx("unsleep")) {
		t.Fatalf("timeline = %v", got)
	}
}

// While the node has no room, the pod must stay asleep: no unsleep until the
// capacity is granted.
func TestWakeWaitsUntilThereIsRoom(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") })
	gate := make(chan struct{})
	ps.Config.Handler.(*server).scale = &fakeScaler{tl: tl, upGate: gate}
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
		if err == nil {
			resp.Body.Close()
		}
	}()

	time.Sleep(500 * time.Millisecond) // upstream is long done
	for _, e := range tl.get() {
		if e == "unsleep" {
			t.Fatalf("pod woken while the node had no room: %v", tl.get())
		}
	}
	close(gate) // room
	<-done
	got := tl.waitFor(5)
	if got[len(got)-1] != "unsleep" {
		t.Fatalf("pod not woken once there was room: %v", got)
	}
}

// With a checkpoint backend nothing may reach the pod before it is awake.
func TestResponseIsHeldUntilWake(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: a\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(100 * time.Millisecond)
		io.WriteString(w, "data: [DONE]\n\n")
	})
	gate := make(chan struct{})
	ps.Config.Handler.(*server).scale = &fakeScaler{tl: tl, upGate: gate}
	got := make(chan string, 1)
	go func() {
		resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
		if err != nil {
			got <- "error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		b := make([]byte, 1)
		resp.Body.Read(b) // first byte
		tl.add("client-first-byte")
		rest, _ := io.ReadAll(resp.Body)
		got <- string(b) + string(rest)
	}()

	time.Sleep(500 * time.Millisecond) // upstream finished, the node has no room yet
	for _, e := range tl.get() {
		if e == "client-first-byte" {
			t.Fatalf("response reached the sleeping pod: %v", tl.get())
		}
	}
	close(gate)
	body := <-got
	if body != "data: a\n\ndata: [DONE]\n\n" {
		t.Fatalf("body = %q", body)
	}
	ev := tl.get()
	idx := func(e string) int {
		for i, x := range ev {
			if x == e {
				return i
			}
		}
		return -1
	}
	if !(idx("unsleep") >= 0 && idx("unsleep") < idx("client-first-byte")) {
		t.Fatalf("response delivered before the wake-up: %v", ev)
	}
}

func TestIdleAfterLinger(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") })
	srv := ps.Config.Handler.(*server)
	srv.cfg.Linger = 100 * time.Millisecond
	srv.scale = &fakeScaler{tl: tl}
	resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	got := tl.waitFor(6)
	if got[len(got)-1] != "scale-idle" || len(got) < 6 {
		t.Fatalf("requests not lowered after the linger time: %v", got)
	}
}

func TestResizeFailureStillWakes(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") })
	ps.Config.Handler.(*server).scale = &fakeScaler{tl: tl, upErr: fmt.Errorf("resize deferred")}
	resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	got := tl.waitFor(5)
	if got[len(got)-1] != "unsleep" {
		t.Fatalf("pod not woken after failed scale-up: %v", got)
	}
}

func TestNoResizeWithoutFreedMemory(t *testing.T) {
	tl := &timeline{}
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") })
	srv := ps.Config.Handler.(*server)
	srv.scale = &fakeScaler{tl: tl}
	fakeBackendOverride("freeze", func() {
		resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	})
	for _, e := range tl.waitFor(3) {
		if strings.HasPrefix(e, "scale-") {
			t.Fatalf("scaled although memory stays resident: %v", tl.get())
		}
	}
}

func TestIsGenerationRequest(t *testing.T) {
	for _, c := range []struct {
		method, path string
		want         bool
	}{
		{"POST", "/v1/chat/completions", true},
		{"POST", "/v1/completions", true},
		{"POST", "/v1/responses", true},
		{"POST", "/v1/messages", true},
		{"POST", "/v1/generate", true},
		{"POST", "/v1/chat/completions/", true},
		{"GET", "/v1/chat/completions", false},
		{"GET", "/v1/models", false},
		{"POST", "/v1/embeddings", false},
	} {
		r := httptest.NewRequest(c.method, c.path, nil)
		if got := isGenerationRequest(r); got != c.want {
			t.Errorf("%s %s = %v, want %v", c.method, c.path, got, c.want)
		}
	}
}

// The pod must not be frozen while it is still sending the request body: a
// frozen client can never finish, so the request would hang forever.
func TestSleepsOnlyAfterRequestBodyIsComplete(t *testing.T) {
	tl := &timeline{}
	var got atomic.Value
	ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.Store(string(b))
		io.WriteString(w, `{"choices":[]}`)
	})
	pr, pw := io.Pipe()
	t.Cleanup(func() { pw.Close() }) // a failed assertion must not leave the request open
	done := make(chan error, 1)
	go func() {
		resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", pr)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		done <- err
	}()
	io.WriteString(pw, `{"messages":[`)
	time.Sleep(300 * time.Millisecond)
	if n := len(tl.get()); n != 0 {
		t.Fatalf("pod slept while the request body was incomplete: %v", tl.get())
	}
	io.WriteString(pw, `1,2,3]}`)
	pw.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	want := []string{"sleep", "upstream POST /v1/chat/completions", "unsleep"}
	if g := tl.waitFor(len(want)); fmt.Sprint(g) != fmt.Sprint(want) {
		t.Fatalf("timeline = %v, want %v", g, want)
	}
	if got.Load() != `{"messages":[1,2,3]}` {
		t.Fatalf("upstream body = %q", got.Load())
	}
}

func post(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":false}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d: %s", resp.StatusCode, b)
	}
	return string(b)
}

func TestSleepDelayShortRequestDoesNotSleep(t *testing.T) {
	tl := &timeline{}
	ps := setupWith(t, tl, func(c *Config) { c.SleepDelay = 300 * time.Millisecond }, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "quick")
	})
	if got := post(t, ps.URL); got != "quick" {
		t.Fatalf("body %q", got)
	}
	time.Sleep(50 * time.Millisecond)
	if got := tl.get(); fmt.Sprint(got) != fmt.Sprint([]string{"upstream POST /v1/chat/completions"}) {
		t.Fatalf("timeline = %v, want only the upstream request", got)
	}
}

func TestSleepDelayLongRequestSleepsAfterTheDelay(t *testing.T) {
	tl := &timeline{}
	ps := setupWith(t, tl, func(c *Config) { c.SleepDelay = 100 * time.Millisecond }, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(400 * time.Millisecond)
		io.WriteString(w, "slow")
	})
	start := time.Now()
	if got := post(t, ps.URL); got != "slow" {
		t.Fatalf("body %q", got)
	}
	if d := time.Since(start); d < 400*time.Millisecond {
		t.Fatalf("answered after %v, before the upstream was done", d)
	}
	// the request starts before the pod sleeps; the pod wakes before the answer
	want := []string{"upstream POST /v1/chat/completions", "sleep", "unsleep"}
	if got := tl.waitFor(len(want)); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("timeline = %v, want %v", got, want)
	}
}

func TestSleepDelaySleepFailureStillDelivers(t *testing.T) {
	tl := &timeline{}
	ps := setupWith(t, tl, func(c *Config) {
		c.SleepDelay = 50 * time.Millisecond
		c.ControlSocketDir = t.TempDir() // no shim socket: sleeping fails
	}, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		io.WriteString(w, "answer")
	})
	if got := post(t, ps.URL); got != "answer" {
		t.Fatalf("body %q", got)
	}
}
