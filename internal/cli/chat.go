package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newChatCmd(flags *globalFlags) *cobra.Command {
	var opts runOptions
	var keepAlive bool
	cmd := &cobra.Command{
		Use:          "chat",
		Short:        "Start an interactive multi-turn session with the local daemon",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return chatDirect(cmd, flags, opts, keepAlive)
		},
	}
	opts.bind(cmd)
	cmd.Flags().BoolVar(&keepAlive, "keep-alive", false, "leave the run active in the daemon after exiting chat")
	return cmd
}

func chatDirect(cmd *cobra.Command, flags *globalFlags, opts runOptions, keepAlive bool) (err error) {
	spec, err := opts.spec()
	if err != nil {
		return err
	}
	client, err := flags.daemonClient()
	if err != nil {
		return err
	}
	ctx, cancel := interruptContext(cmd)
	defer cancel()
	started, err := startRun(ctx, client, spec)
	if err != nil {
		return err
	}
	if err := writeRunHeader(cmd.ErrOrStderr(), started); err != nil {
		return err
	}

	var outputMu sync.Mutex
	out := chatOutput{out: cmd.OutOrStdout(), mu: &outputMu}
	diagnostics := chatOutput{out: cmd.ErrOrStderr(), mu: &outputMu}
	var wg sync.WaitGroup
	var streamErr error
	var runEnded atomic.Bool
	wg.Go(func() {
		var ended bool
		ended, streamErr = streamRunEvents(ctx, client, &agentdv1.SubscribeEventsRequest{RunId: started.GetRunId(), Follow: true},
			&recordRenderer{out: out, jsonOut: flags.jsonOut}, "", false)
		if ended {
			runEnded.Store(true)
		}
		cancel()
	})
	detached := false
	controls := runControls{client: client, runID: started.GetRunId(), sender: spec.GetSender()}
	defer func() {
		cancel()
		wg.Wait()
		if !keepAlive && !detached && !runEnded.Load() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			if _, closeErr := controls.cancel(closeCtx, "chat session closed", "", false, true); closeErr != nil &&
				connect.CodeOf(closeErr) != connect.CodeUnimplemented &&
				connect.CodeOf(closeErr) != connect.CodeFailedPrecondition {
				_, _ = fmt.Fprintf(diagnostics, "warning: close run %s: %v\n", started.GetRunId(), closeErr)
			}
		}
		err = errors.Join(err, streamErr)
	}()

	restoreTTY := enableChatTTYUTF8(cmd.InOrStdin())
	defer restoreTTY()
	scanner := bufio.NewScanner(chatInput{read: cmd.InOrStdin(), done: ctx.Done()})
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return nil
		}
		line, sanitized := sanitizeChatLine(scanner.Text())
		if sanitized {
			if _, writeErr := fmt.Fprintln(diagnostics, "warning: stripped invalid UTF-8 bytes from terminal input"); writeErr != nil {
				return writeErr
			}
		}
		if line == "" {
			continue
		}
		name, rest := splitChatWord(line)
		if name == "/quit" || name == "/exit" {
			return nil
		}
		if name == "/detach" {
			detached = true
			_, _ = fmt.Fprintf(diagnostics, "detached from run %s (still active; use 'agentd watch %s' or 'agentd cancel %s --complete-if-idle')\n",
				started.GetRunId(), started.GetRunId(), started.GetRunId())
			return nil
		}
		if err := dispatchChat(ctx, controls, diagnostics, line, name, rest); err != nil && ctx.Err() == nil {
			if _, writeErr := fmt.Fprintln(diagnostics, err); writeErr != nil {
				return writeErr
			}
		}
	}
	if ctx.Err() != nil && errors.Is(scanner.Err(), context.Canceled) {
		return nil
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read chat input: %w", err)
	}
	return nil
}

func dispatchChat(ctx context.Context, controls runControls, out io.Writer, line, name, rest string) error {
	var result *agentdv1.CommandResult
	var inputID string
	var err error
	switch name {
	case "/abort":
		result, err = controls.abort(ctx, rest, "")
	case "/answer":
		request, answer := splitChatWord(rest)
		decision, text := splitChatWord(answer)
		if request == "" || (decision != "approve" && decision != "deny") {
			return fmt.Errorf("usage: /answer <request-id> <approve|deny> [text]")
		}
		result, err = controls.answer(ctx, &agentdv1.AnswerInteractionCommand{
			RequestId: request, Approved: decision == "approve", AnswerText: text,
		}, "")
	case "/steer", "/interrupt":
		if rest == "" {
			return fmt.Errorf("usage: %s <text>", name)
		}
		mode := agentdv1.DeliveryMode_DELIVERY_MODE_NOW
		if name == "/interrupt" {
			mode = agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT
		}
		result, inputID, err = controls.deliver(ctx, rest, mode, "", "")
	default:
		result, inputID, err = controls.deliver(ctx, line, agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN, "", "")
	}
	if err != nil {
		return err
	}
	return writeHumanReceipt(out, result, inputID)
}

func sanitizeChatLine(raw string) (string, bool) {
	if utf8.ValidString(raw) {
		return strings.TrimSpace(raw), false
	}
	return strings.TrimSpace(strings.ToValidUTF8(raw, "")), true
}

func splitChatWord(s string) (string, string) {
	if i := strings.IndexAny(s, " \t"); i >= 0 {
		return s[:i], strings.TrimSpace(s[i+1:])
	}
	return s, ""
}

type chatOutput struct {
	out io.Writer
	mu  *sync.Mutex
}

func (w chatOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.Write(p)
}

// Reading stays on Cobra's calling goroutine. Cancellation can interrupt a
// file or a ReadCloser; a custom Reader should return promptly from Read.
type chatInput struct {
	read io.Reader
	done <-chan struct{}
}

func (in chatInput) Read(p []byte) (int, error) {
	select {
	case <-in.done:
		return 0, context.Canceled
	default:
	}

	var n int
	var err error
	switch r := in.read.(type) {
	case *os.File:
		n, err = readChatFile(in.done, r, p)
	case io.ReadCloser:
		finished := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			select {
			case <-in.done:
				_ = r.Close()
			case <-finished:
			}
		})
		n, err = r.Read(p)
		close(finished)
		wg.Wait()
	default:
		n, err = in.read.Read(p)
	}
	select {
	case <-in.done:
		return 0, context.Canceled
	default:
		return n, err
	}
}
