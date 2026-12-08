package service

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
)

func TestNewConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fixture.yaml")
	for _, tc := range []struct {
		profile, path, name string
		args                []string
	}{
		{"", "", "agentd-default", []string{"daemon", "run", "--profile", "default"}},
		{"test", path, "agentd-test", []string{"daemon", "run", "--profile", "test", "--config", path}},
	} {
		cfg := NewConfig(tc.profile, tc.path)
		if cfg.Name != tc.name || !slices.Equal(cfg.Arguments, tc.args) || cfg.Option["UserService"] != true {
			t.Fatalf("unexpected service config: %+v", cfg)
		}
	}
}

func TestStopReturnsRunnerError(t *testing.T) {
	want := errors.New("drain failed")
	p := &program{run: func(ctx context.Context) error { <-ctx.Done(); return want }}
	if err := p.Stop(nil); err != nil {
		t.Fatal(err)
	}
	if err := p.Start(nil); err != nil {
		t.Fatal(err)
	}
	if err := p.Stop(nil); !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
	if err := p.Stop(nil); !errors.Is(err, want) {
		t.Fatalf("repeated stop got %v", err)
	}
}

func TestWaitReturnsWhenRunnerExits(t *testing.T) {
	p := &program{run: func(context.Context) error { return nil }}
	if err := p.Start(nil); err != nil {
		t.Fatal(err)
	}
	p.wait()
	if err := p.Stop(nil); err != nil {
		t.Fatal(err)
	}
}
