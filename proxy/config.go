package main

import (
	"time"

	"github.com/caarlos0/env/v11"
)

type Config struct {
	ListenAddr       string `env:"LISTEN_ADDR" envDefault:":8000"`
	TargetURL        string `env:"TARGET_URL,required"`
	ControlSocketDir string `env:"SANDMAN_SOCKET_DIR" envDefault:"/run/sandman"`
	// Sleep=false turns the proxy into a plain reverse proxy (baseline without sandman).
	Sleep bool `env:"SANDMAN_SLEEP" envDefault:"true"`
	// Resize shrinks the pod's resource requests in place while it sleeps (only
	// for backends that really free the memory) and restores them before waking.
	Resize bool `env:"SANDMAN_RESIZE" envDefault:"true"`
	// WakeTimeout bounds how long the proxy waits for the shim to wake a pod
	// (which itself waits until the node has room), not the wait for capacity.
	WakeTimeout time.Duration `env:"SANDMAN_WAKE_TIMEOUT" envDefault:"1h"`
	// Linger is how long a woken pod keeps its wake-up requests before they
	// drop back to the idle level.
	Linger time.Duration `env:"SANDMAN_LINGER" envDefault:"10s"`
	// SleepDelay lets a generation request run this long before the pod is put
	// to sleep. Requests that finish within it never sleep: a sleep/wake cycle
	// costs time, and a pod that gave its capacity away may have to wait for it
	// at the wake-up gate. 0 sleeps at once.
	SleepDelay time.Duration `env:"SANDMAN_SLEEP_DELAY" envDefault:"0s"`
	// Seed, if set, is put into every generation request that has none, for
	// reproducible benchmark runs. SeedField is the name the API uses:
	// "random_seed" for Mistral, "seed" for OpenAI and vLLM.
	Seed      *int64 `env:"SANDMAN_SEED"`
	SeedField string `env:"SANDMAN_SEED_FIELD" envDefault:"seed"`
}

func LoadConfig() (Config, error) {
	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
