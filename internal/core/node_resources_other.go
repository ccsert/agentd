//go:build !linux && !darwin

package core

func hostMemoryBytes() (total, available int64) {
	return 0, 0
}
