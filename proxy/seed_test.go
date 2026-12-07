package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestWithSeed(t *testing.T) {
	for _, tc := range []struct{ name, in, field, want string }{
		{"adds", `{"model":"m","n":1}`, "seed", `{"model":"m","n":1,"seed":42}`},
		{"mistral field", `{"model":"m"}`, "random_seed", `{"model":"m","random_seed":42}`},
		{"keeps the client's seed", `{"seed":7}`, "seed", `{"seed":7}`},
		{"replaces null", `{"seed":null}`, "seed", `{"seed":42}`},
		{"not an object", `[1,2]`, "seed", `[1,2]`},
		{"not json", `nope`, "seed", `nope`},
	} {
		got := string(withSeed([]byte(tc.in), tc.field, 42))
		var a, b map[string]any
		if json.Unmarshal([]byte(got), &a) == nil && json.Unmarshal([]byte(tc.want), &b) == nil {
			ja, _ := json.Marshal(a)
			jb, _ := json.Marshal(b)
			if string(ja) != string(jb) {
				t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
			}
		} else if got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// The seed reaches the upstream for generation requests, with and without
// sleeping, and not for other requests.
func TestSeedIsInjected(t *testing.T) {
	seed := int64(42)
	for _, sleep := range []bool{true, false} {
		tl := &timeline{}
		var got string
		ps := setup(t, tl, func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			got = string(b)
			io.WriteString(w, "{}")
		})
		cfg := &ps.Config.Handler.(*server).cfg
		cfg.Sleep, cfg.Seed, cfg.SeedField = sleep, &seed, "random_seed"
		resp, err := http.Post(ps.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"m"}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if !strings.Contains(got, `"random_seed":42`) || !strings.Contains(got, `"model":"m"`) {
			t.Errorf("sleep=%v: upstream got %q", sleep, got)
		}
		got = ""
		resp, err = http.Post(ps.URL+"/v1/files", "application/json", strings.NewReader(`{"a":1}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if got != `{"a":1}` {
			t.Errorf("sleep=%v: non-generation request changed: %q", sleep, got)
		}
	}
}
