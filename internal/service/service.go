package service

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"

	kservice "github.com/kardianos/service"
)

// Runner is the foreground daemon entry function supervised by kardianos/service.
type Runner func(ctx context.Context) error

type program struct {
	run              Runner
	mu               sync.Mutex
	cancel           context.CancelFunc
	active           *serviceRun
	onUnexpectedExit func()
}

type serviceRun struct {
	done chan struct{}
	err  error
}

func (p *program) Start(svc kservice.Service) error {
	p.mu.Lock()
	if p.active != nil {
		select {
		case <-p.active.done:
		default:
			p.mu.Unlock()
			return fmt.Errorf("service runner already active")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	active := &serviceRun{done: make(chan struct{})}
	p.active = active
	p.mu.Unlock()

	go func() {
		defer close(active.done)
		defer cancel()
		err := p.run(ctx)
		if err != nil && svc != nil {
			if logger, loggerErr := svc.Logger(nil); loggerErr == nil {
				_ = logger.Error(err)
			}
		}
		active.err = err
		if p.onUnexpectedExit != nil && ctx.Err() == nil {
			p.onUnexpectedExit()
		}
	}()
	return nil
}

func (p *program) Stop(_ kservice.Service) error {
	p.mu.Lock()
	cancel := p.cancel
	active := p.active
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if active != nil {
		<-active.done
		return active.err
	}
	return nil
}

// Run delegates to the Windows service dispatcher only when invoked by SCM.
// Foreground commands, launchd and systemd keep normal signal handling.
func Run(ctx context.Context, profile, configPath string, run Runner) error {
	if runtime.GOOS != "windows" || kservice.Interactive() {
		return run(ctx)
	}
	// The Windows dispatcher keeps waiting for SCM requests even if the
	// worker has already drained and returned. Exit only on this process
	// entry path so SCM can apply the installed failure recovery policy.
	p := &program{run: run, onUnexpectedExit: func() { os.Exit(1) }}
	svc, err := kservice.New(p, NewConfig(profile, configPath))
	if err != nil {
		return err
	}
	return svc.Run()
}

// New wraps agentd with kardianos/service so macOS launchd, Linux systemd, and
// Windows Service share a single lifecycle contract.
func New(profile, configPath string, run Runner) (kservice.Service, error) {
	p := &program{run: run}
	cfg := NewConfig(profile, configPath)
	cfg.Option["RunWait"] = p.wait
	svc, err := kservice.New(p, cfg)
	if err != nil || svc.Platform() != "linux-systemd" {
		return svc, err
	}
	return &userUnit{Service: svc, name: cfg.Name + ".service", add: systemctl}, nil
}

// NewConfig builds the OS service configuration for an already resolved config path.
func NewConfig(profile, configPath string) *kservice.Config {
	if profile == "" {
		profile = "default"
	}
	cfg := &kservice.Config{
		Name:        fmt.Sprintf("agentd-%s", profile),
		DisplayName: fmt.Sprintf("agentd (%s)", profile),
		Description: "Open universal AI Agent execution daemon",
		Arguments:   []string{"daemon", "run", "--profile", profile},
		Option: kservice.KeyValue{
			"UserService":            true,
			"RunAtLoad":              true,
			"KeepAlive":              true,
			"Restart":                "always",
			"StartType":              "automatic",
			"OnFailure":              "restart",
			"OnFailureDelayDuration": "5s",
			"OnFailureResetPeriod":   60,
		},
	}
	if configPath != "" {
		cfg.Arguments = append(cfg.Arguments, "--config", configPath)
	}
	return cfg
}

// wait lets Unix service runners return when the daemon exits on its own.
func (p *program) wait() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	p.mu.Lock()
	done := p.active.done
	p.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-done:
	}
}
