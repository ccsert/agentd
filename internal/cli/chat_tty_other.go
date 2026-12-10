//go:build !darwin && !linux

package cli

import "io"

func enableChatTTYUTF8(io.Reader) func() {
	return func() {}
}
