package cli

import (
	"os"
	"runtime"
	"sync"
	"time"

	"golang.org/x/sys/windows"
)

var cancelSynchronousIO = windows.NewLazySystemDLL("kernel32.dll").NewProc("CancelSynchronousIo")

func readChatFile(done <-chan struct{}, file *os.File, p []byte) (int, error) {
	// Inherited console handles use a synchronous ReadConsole on this thread.
	// CancelIoEx also supports pipes opened for overlapped I/O.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	thread, err := windows.OpenThread(windows.THREAD_TERMINATE, false, windows.GetCurrentThreadId())
	if err != nil {
		return 0, err
	}
	defer windows.CloseHandle(thread)

	handle := windows.Handle(file.Fd())
	finished := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-finished:
			return
		case <-done:
		}
		retry := time.NewTicker(10 * time.Millisecond)
		defer retry.Stop()
		for {
			// Cancellation may race with the Read call entering the kernel.
			_, _, _ = cancelSynchronousIO.Call(uintptr(thread))
			_ = windows.CancelIoEx(handle, nil)
			select {
			case <-finished:
				return
			case <-retry.C:
			}
		}
	})
	n, err := file.Read(p)
	close(finished)
	wg.Wait()
	return n, err
}
