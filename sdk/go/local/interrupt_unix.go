//go:build !windows

package local

import "os"

func interrupt(p *os.Process) error { return p.Signal(os.Interrupt) }
