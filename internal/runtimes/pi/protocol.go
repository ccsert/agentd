package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

type request struct {
	Level              string  `json:"level,omitempty"`
	ID                 string  `json:"id"`
	Type               string  `json:"type"`
	Message            *string `json:"message,omitempty"`
	Images             []image `json:"images,omitempty"`
	CustomInstructions string  `json:"customInstructions,omitempty"`
	Cancelled          bool    `json:"cancelled,omitempty"`
	Confirmed          *bool   `json:"confirmed,omitempty"`
	Value              *string `json:"value,omitempty"`
	written            chan error
}

type image struct {
	Type     string `json:"type"`
	Data     string `json:"data"`
	MIMEType string `json:"mimeType"`
}

type frame struct {
	ID           string          `json:"id"`
	Type         string          `json:"type"`
	Command      string          `json:"command"`
	Success      bool            `json:"success"`
	Error        json.RawMessage `json:"error"`
	StatusCode   int             `json:"statusCode"`
	HTTPStatus   int             `json:"http_status"`
	ErrorMessage string          `json:"errorMessage"`
	Message      json.RawMessage `json:"message,omitempty"`
	Data         json.RawMessage `json:"data"`
	Method       string          `json:"method"`
	WillRetry    *bool           `json:"willRetry"`
	Aborted      bool            `json:"aborted"`
	StatusKey    string          `json:"statusKey"`
	StatusText   string          `json:"statusText"`
	Title        string          `json:"title"`
	Options      []string        `json:"options"`
	UITimeout    int64           `json:"timeout"`
	UIMessage    string          `json:"-"`
}

type modelInfo struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Provider      string `json:"provider"`
	ContextWindow int64  `json:"contextWindow"`
}

func (m modelInfo) qualifiedID() string {
	if m.ID != "" && m.Provider != "" && !strings.HasPrefix(m.ID, m.Provider+"/") {
		return m.Provider + "/" + m.ID
	}
	return m.ID
}

type sessionInfo struct {
	ID        string     `json:"sessionId"`
	File      string     `json:"sessionFile"`
	Streaming bool       `json:"isStreaming"`
	Model     *modelInfo `json:"model"`
}

type rpcCall struct {
	command string
	input   *userInput
	reply   chan frame
}

func (s *session) getState(ctx context.Context) (sessionInfo, error) {
	var state sessionInfo
	err := s.call(ctx, request{Type: "get_state"}, nil, &state)
	return state, err
}

func (s *session) call(ctx context.Context, req request, input *userInput, data any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.ID == "" {
		req.ID = uuid.NewString()
	}
	call := rpcCall{command: req.Type, input: input, reply: make(chan frame, 1)}
	s.mu.Lock()
	s.calls[req.ID] = call
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.calls, req.ID)
		s.mu.Unlock()
	}()
	select {
	case s.writes <- req:
	case <-s.stop:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	}
	resp, err := s.awaitReply(ctx, call)
	if err != nil {
		return err
	}
	if !resp.Success {
		failure := s.rpcFailure(resp)
		message := fmt.Sprintf("Pi %s rejected: %s", req.Type, failure.Message)
		if runtimes.UpstreamObserved(failure) {
			message = fmt.Sprintf("%s: %s", failure.Code, message)
		}
		return &rejectedCall{message: message, failure: failure}
	}
	if data != nil && len(resp.Data) > 0 {
		if err := json.Unmarshal(resp.Data, data); err != nil {
			return fmt.Errorf("decode Pi %s response: %w", req.Type, err)
		}
	}
	return nil
}

func (s *session) awaitReply(ctx context.Context, call rpcCall) (frame, error) {
	var err error
	select {
	case resp := <-call.reply:
		return resp, nil
	case <-s.stop:
		err = io.ErrClosedPipe
	case <-ctx.Done():
		err = ctx.Err()
	}
	// A reply already read from stdout remains valid after process exit.
	select {
	case resp := <-call.reply:
		return resp, nil
	default:
	}
	if ctx.Err() != nil {
		// The command may have reached Pi before its reply timed out.
		s.fail("Pi RPC reply timed out after sending " + call.command)
	}
	return frame{}, err
}

func (s *session) writeLoop(stdin io.Writer) {
	enc := json.NewEncoder(stdin)
	for {
		select {
		case <-s.stop:
			return
		case req := <-s.writes:
			err := enc.Encode(req)
			if req.written != nil {
				req.written <- err
			}
			if err != nil {
				s.fail("write to Pi RPC stdin")
				return
			}
		}
	}
}

func (s *session) readLoop(stdout io.Reader) {
	lines := bufio.NewScanner(stdout)
	lines.Buffer(make([]byte, 64*1024), 64*1024*1024)
	for lines.Scan() {
		raw := string(lines.Bytes())
		var event frame
		if err := json.Unmarshal(lines.Bytes(), &event); err != nil || event.Type == "" {
			s.mu.Lock()
			s.native(event.Type, raw)
			s.mu.Unlock()
			s.fail("invalid Pi RPC frame")
			return
		}
		s.receive(event, raw)
	}
	if lines.Err() != nil {
		s.fail("could not read Pi RPC frame")
	}
}

func (s *session) receive(event frame, raw string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if event.Type == "response" && event.Command == "get_state" && event.Success && s.recording && s.handle == "" {
		if call, ok := s.calls[event.ID]; ok && call.command == event.Command {
			s.sessionOpened(event.Data)
		}
	}
	s.native(event.Type, raw)
	if event.Type == "extension_ui_request" {
		_ = json.Unmarshal(event.Message, &event.UIMessage)
		s.receiveUI(event)
		return
	}
	if event.Type == "response" {
		if event.ID != "" && event.ID == s.statsID && event.Command == "get_session_stats" {
			s.recordContextStats(event)
			return
		}
		call, ok := s.calls[event.ID]
		if ok && call.command == event.Command {
			delete(s.calls, event.ID)
			if event.Success && call.input != nil {
				s.inputAccepted(call)
			}
			if event.Success && event.Command == "compact" {
				var result struct {
					Usage *usage `json:"usage"`
				}
				if json.Unmarshal(event.Data, &result) == nil {
					s.recordUsage(result.Usage, "", "")
				}
			}
			call.reply <- event
		}
		return
	}
	s.project(event, raw)
}

type rejectedCall struct {
	message string
	failure *pb.FailureDetail
}

func (e *rejectedCall) Error() string { return e.message }

func (s *session) rpcFailure(event frame) *pb.FailureDetail {
	failure := runtimes.UpstreamFailure(spi.UpstreamFailureInput{
		HTTPStatus: max(event.HTTPStatus, event.StatusCode), Message: event.ErrorMessage,
	}, event.Error, event.Data, event.Message)
	if !runtimes.UpstreamObserved(failure) {
		if upstream := s.stderr.Failure(pb.FailureCode_FAILURE_CODE_INTERNAL); upstream != nil {
			failure = upstream
		}
	}
	return s.diagnostics.Failure(failure)
}
