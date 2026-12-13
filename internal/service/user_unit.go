package service

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"time"

	kservice "github.com/kardianos/service"
)

// The service library enables its systemd unit under multi-user.target.
// Also attach it to the user manager's default target. The library still
// owns the unit file, disable, removal, and reload operations.
type userUnit struct {
	kservice.Service
	name string
	add  func(...string) error
}

func (s *userUnit) Install() error {
	if err := s.Service.Install(); err != nil {
		return err
	}
	if err := s.add("--user", "add-wants", "default.target", s.name); err != nil {
		return errors.Join(fmt.Errorf("enable %s under the user default target: %w", s.name, err), s.Service.Uninstall())
	}
	return nil
}

func systemctl(args ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "systemctl", args...)
	cmd.WaitDelay = time.Second
	return cmd.Run()
}
