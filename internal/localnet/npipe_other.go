//go:build !windows

package localnet

import (
	"context"
	"errors"
	"net"
)

var errNamedPipeUnsupported = errors.New("windows named pipes are unsupported on this platform")

func listenNamedPipe(string) (net.Listener, error) {
	return nil, errNamedPipeUnsupported
}

func dialNamedPipe(context.Context, string) (net.Conn, error) {
	return nil, errNamedPipeUnsupported
}
