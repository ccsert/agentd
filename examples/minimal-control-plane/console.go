package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/mattn/go-isatty"
)

const consoleHelp = `machines | runs | help | quit
dispatch <runtime> [--machine=<id>] [--workdir=<path>] [--model=<model>] [--resume=<handle>] <prompt>
events <run-id> | watch <run-id>
steer <run-id> <message> | after <run-id> <message> | interrupt <run-id> <message>
abort <run-id> [reason] | cancel <run-id> [reason] | fence <run-id>`

func stdinIsTerminal() bool { return isatty.IsTerminal(os.Stdin.Fd()) }

type consoleWriter struct {
	mu sync.Mutex
	io.Writer
}

func (w *consoleWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Writer.Write(data)
}

func (m *minimalCP) console(ctx context.Context, stop context.CancelFunc, in io.Reader, stdout io.Writer) {
	out := &consoleWriter{Writer: stdout}
	fmt.Fprintln(out, consoleHelp)
	ctx, stopWatching := context.WithCancel(ctx)
	var watchers sync.WaitGroup
	defer func() {
		stopWatching()
		watchers.Wait()
	}()
	printJSON := func(value any, err error) {
		if err != nil {
			fmt.Fprintln(out, err)
			return
		}
		_ = json.NewEncoder(out).Encode(value)
	}
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for ctx.Err() == nil && scanner.Scan() {
		action, rest := nextWord(scanner.Text())
		id, message := nextWord(rest)
		switch action {
		case "":
		case "help":
			fmt.Fprintln(out, consoleHelp)
		case "quit":
			stop()
			return
		case "machines":
			printJSON(m.machineViews(), nil)
		case "runs":
			printJSON(m.runViews(), nil)
		case "dispatch":
			request, err := parseDispatch(id, message)
			if err != nil {
				fmt.Fprintln(out, err)
				continue
			}
			printJSON(m.dispatch(request))
		case "fence":
			printJSON(m.fence(id))
		case "watch", "events":
			m.mu.Lock()
			exists := m.runs[id] != nil
			m.mu.Unlock()
			if !exists {
				fmt.Fprintln(out, notFound("run"))
				continue
			}
			watchers.Go(func() {
				_ = m.follow(ctx, id, func(rec *pb.RecordEnvelope) error { return writeRecord(out, rec) })
			})
		case "steer", "after", "interrupt", "abort", "cancel":
			in := commandRequest{Content: message, Reason: message}
			switch action {
			case "after":
				action, in.Mode = "steer", "after_turn"
			case "interrupt":
				action, in.Mode = "steer", "interrupt"
			}
			cmd, err := buildCommand(action, in)
			if err != nil {
				fmt.Fprintln(out, err)
				continue
			}
			commandID, err := m.queueCommand(id, cmd)
			printJSON(commandResponse{CommandID: commandID}, err)
		default:
			fmt.Fprintf(out, "unknown command %q (type help)\n", action)
		}
	}
	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		fmt.Fprintf(out, "console input: %v\n", err)
	}
}

func nextWord(s string) (string, string) {
	s = strings.TrimSpace(s)
	if i := strings.IndexAny(s, " \t"); i >= 0 {
		return s[:i], strings.TrimSpace(s[i+1:])
	}
	return s, ""
}

func parseDispatch(runtime, args string) (dispatchRequest, error) {
	in := dispatchRequest{RuntimeID: runtime}
	for strings.HasPrefix(args, "--") {
		option, tail := nextWord(args)
		if option == "--" {
			args = tail
			break
		}
		name, value, ok := strings.Cut(option, "=")
		if !ok || value == "" {
			return in, invalid("expected --option=value")
		}
		switch name {
		case "--machine":
			in.MachineID = value
		case "--workdir":
			in.Workdir = value
		case "--model":
			in.Model = value
		case "--resume":
			in.NativeSessionHandle = value
		default:
			return in, invalid("unknown dispatch option " + name)
		}
		args = tail
	}
	in.Prompt = args
	return in, nil
}
