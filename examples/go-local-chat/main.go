// Command go-local-chat streams a single answer from a local runtime.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	agentd "agentd.dev/agentd/sdk/go/local"
)

func main() {
	executable := flag.String("agentd", "", "absolute path to agentd (empty to attach only)")
	profile := flag.String("profile", "local-chat", "dedicated personal profile")
	opts := agentd.SessionOptions{SingleTurn: true, ApprovalMode: "unattended"}
	flag.StringVar(&opts.Runtime, "runtime", "", "installed runtime ID")
	flag.StringVar(&opts.Model, "model", "", "model ID (empty for runtime default)")
	flag.StringVar(&opts.Directory, "project", "", "absolute directory selected by the user (empty for scratch)")
	flag.StringVar(&opts.ReasoningEffort, "effort", "", "model reasoning effort")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, agentd.Options{Profile: *profile, Executable: *executable}, opts, strings.Join(flag.Args(), " ")); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, hostOptions agentd.Options, sessionOptions agentd.SessionOptions, prompt string) (err error) {
	if strings.TrimSpace(prompt) == "" {
		return errors.New("provide a prompt after the flags")
	}
	host, err := agentd.EnsureLocal(ctx, hostOptions)
	if err != nil {
		return err
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		err = errors.Join(err, host.Close(shutdown))
	}()
	session, err := host.NewSession(ctx, sessionOptions)
	if err != nil {
		return err
	}
	if err := session.Send(ctx, prompt); err != nil {
		return err
	}
	for event, err := range session.Events(ctx) {
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return errors.Join(err, session.Cancel(cleanup))
		}
		if event.Text != "" {
			fmt.Print(event.Text)
		}
		if event.Terminal {
			fmt.Println()
			return event.Err()
		}
	}
	return errors.New("run ended without a terminal record")
}
