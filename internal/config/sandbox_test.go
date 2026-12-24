package config_test

import (
	"testing"

	"agentd.dev/agentd/internal/config"
)

func TestSandboxConfigValidation(t *testing.T) {
	base, err := config.DefaultConfig("sandbox-test")
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("default config should validate: %v", err)
	}
	if base.Sandbox.DefaultNetwork != "bridge" || base.Sandbox.DefaultRuntime != "runc" {
		t.Fatalf("unexpected sandbox defaults: %+v", base.Sandbox)
	}

	cases := []struct {
		name   string
		mutate func(*config.Config)
		wantOK bool
	}{
		{
			name: "allow gvisor and custom network",
			mutate: func(c *config.Config) {
				c.Sandbox.AllowedRuntimes = []string{"runc", "runsc"}
				c.Sandbox.DefaultRuntime = "runsc"
				c.Sandbox.AllowedNetworks = []string{"bridge", "agentd-shared", "none"}
				c.Sandbox.DefaultNetwork = "agentd-shared"
				c.Sandbox.ContainerUser = "1000:1000"
				c.Sandbox.ProxyEnv = map[string]string{"HTTPS_PROXY": "http://proxy.internal:8080"}
			},
			wantOK: true,
		},
		{
			name:   "reject root uid",
			mutate: func(c *config.Config) { c.Sandbox.ContainerUser = "0:1000" },
		},
		{
			name:   "reject root gid",
			mutate: func(c *config.Config) { c.Sandbox.ContainerUser = "1000:0" },
		},
		{
			name:   "reject root name",
			mutate: func(c *config.Config) { c.Sandbox.ContainerUser = "root" },
		},
		{
			name:   "reject container network namespace sharing",
			mutate: func(c *config.Config) { c.Sandbox.AllowedNetworks = []string{"container:other"} },
		},
		{
			name: "reject default network outside allowlist",
			mutate: func(c *config.Config) {
				c.Sandbox.AllowedNetworks = []string{"none"}
				c.Sandbox.DefaultNetwork = "bridge"
			},
		},
		{
			name: "reject default runtime outside allowlist",
			mutate: func(c *config.Config) {
				c.Sandbox.AllowedRuntimes = []string{"runc"}
				c.Sandbox.DefaultRuntime = "kata"
			},
		},
		{
			name: "reject default memory above max",
			mutate: func(c *config.Config) {
				c.Sandbox.MaxMemoryMB = 1024
				c.Sandbox.DefaultMemoryMB = 2048
			},
		},
		{
			name:   "reject non-proxy env in proxy_env",
			mutate: func(c *config.Config) { c.Sandbox.ProxyEnv = map[string]string{"LD_PRELOAD": "/bad.so"} },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mutate(&cfg)
			err := cfg.Validate()
			if (err == nil) != tc.wantOK {
				t.Fatalf("Validate() = %v, wantOK=%v", err, tc.wantOK)
			}
		})
	}
}
