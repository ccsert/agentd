package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(logger); err != nil {
		logger.Error("control plane stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	addr := os.Getenv("AGENTD_CP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:17430"
	}
	pollOnly := flag.Bool("poll-only", false, "disable Attach and advertise HTTP/1.1 polling")
	interactive := flag.Bool("interactive", stdinIsTerminal(), "read console commands from stdin")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cp := newMinimalCP(logger, *pollOnly)
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{
		Addr: addr, Handler: cp.handler(), Protocols: protocols,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	cp.endpoint = (&url.URL{Scheme: "http", Host: listener.Addr().String()}).String()
	var wg sync.WaitGroup
	if *interactive {
		wg.Go(func() {
			err := withConsoleInput(ctx, func(input io.Reader) { cp.console(ctx, stop, input, os.Stdout) })
			if err != nil {
				logger.Error("console input unavailable", "error", err)
			}
		})
	}
	wg.Go(func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if server.Shutdown(shutdown) != nil {
			_ = server.Close()
		}
	})
	logger.Info("control plane listening", "addr", listener.Addr(), "poll_only", *pollOnly)
	err = server.Serve(listener)
	stop()
	wg.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}
