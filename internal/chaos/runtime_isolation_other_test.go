//go:build !linux

package chaos_test

import "testing"

func chaosTreeReaper(*testing.T) func(int) { return func(int) {} }
