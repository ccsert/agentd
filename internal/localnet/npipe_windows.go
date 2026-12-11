//go:build windows

package localnet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var waitNamedPipeW = windows.NewLazySystemDLL("kernel32.dll").NewProc("WaitNamedPipeW")

type pipeAddr string

func (a pipeAddr) Network() string { return "npipe" }
func (a pipeAddr) String() string  { return string(a) }

type pipeListener struct {
	addr    pipeAddr
	name    *uint16
	attrs   windows.SecurityAttributes
	cancel  windows.Handle
	closed  chan struct{}
	once    sync.Once
	mu      sync.Mutex // serializes Accept calls and protects the listening instance
	pending windows.Handle
}

func listenNamedPipe(path string) (net.Listener, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	attrs, err := ownerOnlySecurity()
	if err != nil {
		return nil, err
	}
	cancel, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return nil, err
	}
	ln := &pipeListener{addr: pipeAddr(path), name: name, attrs: attrs, cancel: cancel, closed: make(chan struct{})}
	ln.pending, err = ln.createInstance(windows.FILE_FLAG_FIRST_PIPE_INSTANCE)
	if err != nil {
		_ = windows.CloseHandle(cancel)
		return nil, err
	}
	return ln, nil
}

func (ln *pipeListener) createInstance(flags uint32) (windows.Handle, error) {
	const bufferSize = 64 * 1024
	handle, err := windows.CreateNamedPipe(ln.name,
		windows.PIPE_ACCESS_DUPLEX|windows.FILE_FLAG_OVERLAPPED|flags,
		windows.PIPE_TYPE_BYTE|windows.PIPE_READMODE_BYTE|windows.PIPE_WAIT|windows.PIPE_REJECT_REMOTE_CLIENTS,
		windows.PIPE_UNLIMITED_INSTANCES, bufferSize, bufferSize, 0, &ln.attrs)
	if err != nil {
		return handle, fmt.Errorf("create named pipe %s: %w", ln.addr, err)
	}
	return handle, nil
}

func (ln *pipeListener) Addr() net.Addr { return ln.addr }

func (ln *pipeListener) Accept() (net.Conn, error) {
	ln.mu.Lock()
	defer ln.mu.Unlock()

	for {
		select {
		case <-ln.closed:
			return nil, net.ErrClosed
		default:
		}
		if err := awaitPipeClient(ln.pending, ln.cancel); err != nil {
			if errors.Is(err, windows.ERROR_NO_DATA) {
				// The client connected and closed before ConnectNamedPipe.
				if err := windows.DisconnectNamedPipe(ln.pending); err != nil {
					return nil, err
				}
				continue
			}
			return nil, err
		}
		// Keep the name reserved even if this client closes before the next
		// Accept. Newly arriving clients can use the replacement immediately.
		next, err := ln.createInstance(0)
		if err != nil {
			return nil, err
		}
		handle := ln.pending
		ln.pending = next
		return newPipeConn(handle, ln.addr)
	}
}

func (ln *pipeListener) Close() error {
	err := net.ErrClosed
	ln.once.Do(func() {
		close(ln.closed)
		signalErr := windows.SetEvent(ln.cancel)
		ln.mu.Lock()
		defer ln.mu.Unlock()
		err = errors.Join(signalErr, windows.CloseHandle(ln.pending), windows.CloseHandle(ln.cancel))
	})
	return err
}

func awaitPipeClient(handle, cancel windows.Handle) error {
	event, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(event)
	ov := &windows.Overlapped{HEvent: event}
	var pin runtime.Pinner
	pin.Pin(ov)
	defer pin.Unpin()
	err = windows.ConnectNamedPipe(handle, ov)
	switch {
	case err == nil, errors.Is(err, windows.ERROR_PIPE_CONNECTED):
		return nil
	case !errors.Is(err, windows.ERROR_IO_PENDING):
		return err
	}

	// Place cancellation first so a waiting Accept stops when Close wins.
	state, waitErr := windows.WaitForMultipleObjects([]windows.Handle{cancel, event}, false, windows.INFINITE)
	var done uint32
	if waitErr == nil && state == windows.WAIT_OBJECT_0+1 {
		return windows.GetOverlappedResult(handle, ov, &done, false)
	}
	_ = windows.CancelIoEx(handle, ov)
	// The kernel still owns the OVERLAPPED until completion, even on cancel.
	_ = windows.GetOverlappedResult(handle, ov, &done, true)
	if waitErr != nil {
		return waitErr
	}
	return net.ErrClosed
}

func dialNamedPipe(ctx context.Context, path string) (net.Conn, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Limit impersonation by the server to reading the client's identity.
		flags := uint32(windows.FILE_FLAG_OVERLAPPED | windows.SECURITY_SQOS_PRESENT | windows.SECURITY_IDENTIFICATION)
		h, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE,
			0, nil, windows.OPEN_EXISTING, flags, 0)
		if err == nil {
			if err := ctx.Err(); err != nil {
				_ = windows.CloseHandle(h)
				return nil, err
			}
			return newPipeConn(h, pipeAddr(path))
		}
		if !errors.Is(err, windows.ERROR_PIPE_BUSY) {
			return nil, err
		}
		// WaitNamedPipe is synchronous. Bound each wait to check cancellation
		// without launching a goroutine that could outlive the dial.
		wait := 50 * time.Millisecond
		if deadline, ok := ctx.Deadline(); ok {
			wait = min(wait, time.Until(deadline))
			if wait <= 0 {
				return nil, context.DeadlineExceeded
			}
		}
		ok, _, waitErr := waitNamedPipeW.Call(uintptr(unsafe.Pointer(name)), uintptr((wait+time.Millisecond-1)/time.Millisecond))
		runtime.KeepAlive(name)
		if ok == 0 && !errors.Is(waitErr, windows.ERROR_SEM_TIMEOUT) {
			return nil, waitErr
		}
	}
}

// os.File registers an overlapped pipe handle with the Go runtime's IOCP
// poller. It provides ReadFile/WriteFile, deadlines and CancelIoEx on close.
type pipeConn struct {
	*os.File
	addr pipeAddr
}

func newPipeConn(handle windows.Handle, addr pipeAddr) (*pipeConn, error) {
	file := os.NewFile(uintptr(handle), string(addr))
	if err := file.SetDeadline(time.Time{}); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("initialize named pipe polling: %w", err)
	}
	return &pipeConn{File: file, addr: addr}, nil
}

func (c *pipeConn) LocalAddr() net.Addr  { return c.addr }
func (c *pipeConn) RemoteAddr() net.Addr { return c.addr }

func (c *pipeConn) Read(b []byte) (int, error) {
	n, err := c.File.Read(b)
	if errors.Is(err, windows.ERROR_BROKEN_PIPE) || errors.Is(err, windows.ERROR_PIPE_NOT_CONNECTED) ||
		errors.Is(err, windows.ERROR_NO_DATA) {
		err = io.EOF
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		// net/http expects a net.Error when it aborts a connection's pending read.
		// os.File wraps this error in a PathError without the net.Error contract.
		err = os.ErrDeadlineExceeded
	}
	if errors.Is(err, os.ErrClosed) {
		err = net.ErrClosed
	}
	return n, err
}
