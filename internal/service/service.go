package service

import (
	"context"
	"fmt"
	"sync"

	kservice "github.com/kardianos/service"
)

// Runner is the foreground daemon entry function supervised by kardianos/service.
type Runner func(ctx context.Context) error

type program struct {
	run    Runner
	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

func (p *program) Start(_ kservice.Service) error {
	ctx, cancel := context.WithCancel(context.Background())
	p.mu.Lock()
	p.cancel = cancel
	p.done = make(chan struct{})
	p.mu.Unlock()

	go func() {
		defer close(p.done)
		_ = p.run(ctx)
	}()
	return nil
}

func (p *program) Stop(_ kservice.Service) error {
	p.mu.Lock()
	cancel := p.cancel
	done := p.done
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	return nil
}

// New wraps agentd with kardianos/service so macOS launchd, Linux systemd, and
// Windows Service share a single lifecycle contract.
func New(profile string, run Runner) (kservice.Service, error) {
	if profile == "" {
		profile = "default"
	}
	cfg := &kservice.Config{
		Name:        fmt.Sprintf("agentd-%s", profile),
		DisplayName: fmt.Sprintf("agentd (%s)", profile),
		Description: "Open universal AI Agent execution daemon",
		Arguments:   []string{"daemon", "run", "--profile", profile},
		Option: kservice.KeyValue{
			"UserService": true,
		},
	}
	return kservice.New(&program{run: run}, cfg)
}
