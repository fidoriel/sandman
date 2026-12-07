package main

import (
	"bytes"
	"net/http"
)

// bufferedResponse collects a response instead of sending it. While the pod
// sleeps with a checkpoint backend, its sockets do not exist and the shim
// drops incoming packets, so anything written to it would be lost and only
// come back with TCP's retransmission backoff, which grows to many seconds and
// keeps the freshly woken pod holding its memory while it waits. So the
// response is held back and written once the pod is awake.
type bufferedResponse struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func newBufferedResponse() *bufferedResponse {
	return &bufferedResponse{header: http.Header{}}
}

func (b *bufferedResponse) Header() http.Header { return b.header }

func (b *bufferedResponse) WriteHeader(status int) {
	if b.status == 0 {
		b.status = status
	}
}

func (b *bufferedResponse) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	return b.body.Write(p)
}

// Flush is a no-op: nothing leaves before the pod is awake.
func (b *bufferedResponse) Flush() {}

// replay sends the collected response to w.
func (b *bufferedResponse) replay(w http.ResponseWriter) {
	for k, v := range b.header {
		w.Header()[k] = v
	}
	if b.status == 0 {
		b.status = http.StatusOK
	}
	w.WriteHeader(b.status)
	_, _ = w.Write(b.body.Bytes())
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}
