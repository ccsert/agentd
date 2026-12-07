package localnet

import (
	"context"
	"errors"
	"net"
)

var errUnixUnsupported = errors.New("unix domain sockets are unsupported on Windows")

func listenUnix(string) (net.Listener, error) {
	return nil, errUnixUnsupported
}

func dialUnix(context.Context, string) (net.Conn, error) {
	return nil, errUnixUnsupported
}
