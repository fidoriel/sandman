package main

import (
	"github.com/caarlos0/env/v11"
)

type Config struct {
	ListenAddr       string `env:"LISTEN_ADDR" envDefault:":8000"`
	TargetURL        string `env:"TARGET_URL,required"`
	ControlSocketDir string `env:"SANDMAN_SOCKET_DIR" envDefault:"/run/sandman"`
}

func LoadConfig() (Config, error) {
	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
