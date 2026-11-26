package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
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
	slog.Info("starting proxy", "listen", cfg.ListenAddr, "target", target.String())
	if err := http.ListenAndServe(cfg.ListenAddr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handle(w, r, cfg, proxy)
	})); err != nil {
		return fmt.Errorf("serve HTTP: %w", err)
	}
	return nil
}

// handle proxies the request to the provider API. For generation requests the
// requesting pod's container is slept for the duration of the request and
// unslept once the final completion has been delivered (ServeHTTP returns
// after the last SSE chunk / end of the response).
func handle(w http.ResponseWriter, r *http.Request, cfg Config, proxy *httputil.ReverseProxy) {
	if !isGenerationRequest(r) {
		proxy.ServeHTTP(w, r)
		return
	}
	if err := sleepPod(r.Context(), r, cfg, "sleep"); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	// Wake the pod once ServeHTTP returns: after the final completion has been
	// delivered, or when the request dies (upstream error, client gone). The
	// client may already have hung up, so the unsleep must not depend on its context.
	defer func() {
		if err := sleepPod(context.WithoutCancel(r.Context()), r, cfg, "unsleep"); err != nil {
			slog.Error("unsleep pod", "error", err)
		}
	}()
	proxy.ServeHTTP(w, r)
}

func sleepPod(ctx context.Context, r *http.Request, cfg Config, command string) error {
	cs, err := newKubernetesClient()
	if err != nil {
		return err
	}
	podID, err := podIDForRequest(ctx, cs, r)
	if err != nil {
		return err
	}
	conn, err := openControlSocket(ctx, filepath.Join(cfg.ControlSocketDir, podID+".sock"))
	if err != nil {
		return err
	}
	defer conn.Close()
	return sendCommand(conn, command)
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
