//go:build !linux && !windows

package procgroup

import "testing"

func enableSubreaper(_ *testing.T)            {}
func reapOrphan(_ *testing.T, _ *processTree) {}
