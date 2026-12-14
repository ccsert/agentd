package codex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	rpcTimeout     = 15 * time.Second
	maxNativeBytes = 64 << 10
	maxWireBytes   = 4 << 20
)

var (
	errSessionClosed    = errors.New("codex app-server session closed")
	errMissingResult    = errors.New("missing RPC result")
	errResponseTooLarge = errors.New("codex response exceeded the size limit")
)

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *rpcError) Error() string { return fmt.Sprintf("RPC %d: %s", e.Code, e.Message) }

type rpcMessage struct {
	ID         json.RawMessage `json:"id"`
	Method     string          `json:"method"`
	Params     json.RawMessage `json:"params"`
	Result     json.RawMessage `json:"result"`
	Error      *rpcError       `json:"error"`
	localError error
}

type rpcCall struct {
	method string
	reply  chan rpcMessage
}

type writeRequest struct {
	data []byte
	done chan error
}

// unsentError distinguishes a request that never reached the writer from one
// whose outcome may be unknown after cancellation.
type unsentError struct{ cause error }

func (e *unsentError) Error() string { return e.cause.Error() }
func (e *unsentError) Unwrap() error { return e.cause }

func (s *session) initialize(ctx context.Context) error {
	params := struct {
		ClientInfo struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"clientInfo"`
		Capabilities struct {
			Experimental bool `json:"experimentalApi"`
		} `json:"capabilities"`
	}{}
	params.ClientInfo.Name, params.ClientInfo.Version = "agentd", "0.2.0"
	params.Capabilities.Experimental = true
	if err := s.call(ctx, "initialize", params, nil); err != nil {
		return err
	}
	return s.write(ctx, struct {
		JSONRPC string `json:"jsonrpc"`
		Method  string `json:"method"`
	}{"2.0", "initialized"})
}

func (s *session) call(ctx context.Context, method string, params any, result any) error {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	s.mu.Lock()
	s.nextID++
	id := s.nextID
	call := rpcCall{method: method, reply: make(chan rpcMessage, 1)}
	s.calls[id] = call
	switch method {
	case "config/read", "mcpServerStatus/list", "thread/turns/list":
		// Even a reply that arrives after the verification timeout can contain
		// a full configuration or upstream tool metadata.
		s.privateReplies[id] = struct{}{}
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.calls, id)
		s.mu.Unlock()
	}()

	request := struct {
		JSONRPC string `json:"jsonrpc"`
		ID      int64  `json:"id"`
		Method  string `json:"method"`
		Params  any    `json:"params"`
	}{"2.0", id, method, params}
	if err := s.write(ctx, request); err != nil {
		return fmt.Errorf("codex %s: %w", method, err)
	}

	var reply rpcMessage
	select {
	case reply = <-call.reply:
	case <-ctx.Done():
		return fmt.Errorf("codex %s: %w", method, ctx.Err())
	case <-s.stop:
		// EOF may follow the final response immediately.
		select {
		case reply = <-call.reply:
		default:
			return fmt.Errorf("codex %s: %w", method, errSessionClosed)
		}
	}
	if reply.Error != nil {
		return fmt.Errorf("codex %s: %w", method, reply.Error)
	}
	if reply.localError != nil {
		return fmt.Errorf("codex %s: %w", method, reply.localError)
	}
	if len(reply.Result) == 0 {
		return fmt.Errorf("codex %s: %w", method, errMissingResult)
	}
	if result != nil {
		if err := json.Unmarshal(reply.Result, result); err != nil {
			return fmt.Errorf("decode codex %s response: %w", method, err)
		}
	}
	return nil
}

func (s *session) respond(ctx context.Context, id json.RawMessage, result any, rpcErr *rpcError) error {
	return s.write(ctx, struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  any             `json:"result,omitempty"`
		Error   *rpcError       `json:"error,omitempty"`
	}{"2.0", id, result, rpcErr})
}

func (s *session) write(ctx context.Context, frame any) error {
	data, err := json.Marshal(frame)
	if err != nil {
		return &unsentError{fmt.Errorf("encode codex frame: %w", err)}
	}
	if err := ctx.Err(); err != nil {
		return &unsentError{err}
	}
	req := writeRequest{data: append(data, '\n'), done: make(chan error, 1)}
	select {
	case s.writes <- req:
	case <-ctx.Done():
		return &unsentError{ctx.Err()}
	case <-s.stop:
		return &unsentError{errSessionClosed}
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stop:
		select {
		case err := <-req.done:
			return err
		default:
			return errSessionClosed
		}
	}
}

func (s *session) writeLoop(pipe io.Writer) {
	for {
		select {
		case <-s.stop:
			return
		case req := <-s.writes:
			_, err := pipe.Write(req.data)
			req.done <- err
			if err != nil {
				s.processFailure("write to codex app-server failed")
				return
			}
		}
	}
}

func (s *session) readLoop(pipe io.Reader) {
	defer close(s.readDone)
	reader := bufio.NewReaderSize(pipe, 32<<10)
	for {
		data, size, err := readFrame(reader)
		if size != 0 && !s.handleFrame(data, size) {
			return
		}
		if err != nil {
			s.processFailure("codex app-server stdout closed unexpectedly")
			return
		}
	}
}

// readFrame retains only a bounded parse prefix, draining the rest of the
// line so the next frame is still readable.
func readFrame(reader *bufio.Reader) ([]byte, int, error) {
	var data []byte
	size := 0
	for {
		fragment, err := reader.ReadSlice('\n')
		fragment = bytes.TrimSuffix(fragment, []byte{'\n'})
		size += len(fragment)
		data = append(data, fragment[:min(len(fragment), maxWireBytes-len(data))]...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return data, size, err
		}
	}
}

func frameHeader(data []byte) (msg rpcMessage) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return msg
	}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			break
		}
		switch token {
		case "id":
			err = decoder.Decode(&msg.ID)
		case "method":
			err = decoder.Decode(&msg.Method)
		default:
			err = decoder.Decode(new(json.RawMessage))
		}
		if err != nil || (msg.Method != "" && len(msg.ID) != 0) {
			break
		}
	}
	return msg
}

func (s *session) handleFrame(raw []byte, size int) bool {
	if len(bytes.TrimSpace(raw)) == 0 && size <= maxWireBytes {
		return true
	}
	var msg rpcMessage
	oversized := size > maxWireBytes
	switch {
	case oversized:
		msg = frameHeader(raw)
	case json.Unmarshal(raw, &msg) != nil:
		s.processFailure("codex app-server sent invalid JSON")
		return false
	}
	request := len(msg.ID) != 0 && string(msg.ID) != "null"
	kind := msg.Method
	if kind == "" {
		kind = "response"
		if msg.Error != nil {
			kind = "error"
		}
	}
	truncated := size > maxNativeBytes
	rawJSON := ""
	if truncated {
		// Keep the audit value valid JSON and avoid recording part of a
		// secret that could straddle the truncation boundary.
		rawJSON = fmt.Sprintf(`{"truncated":true,"originalBytes":%d}`, size)
	} else {
		rawJSON = string(raw)
	}

	var notice notification
	if msg.Method != "" && len(msg.Params) != 0 {
		_ = json.Unmarshal(msg.Params, &notice)
	}
	// Do not duplicate private questions in an untyped diagnostic payload.
	if msg.Method == "item/tool/requestUserInput" {
		for _, q := range notice.Questions {
			if q.IsSecret {
				rawJSON = `{"redacted":true}`
				break
			}
		}
	}
	s.mu.Lock()
	if s.ignoreParkedFrameLocked(msg, notice, request) {
		s.mu.Unlock()
		if request {
			return s.rejectRequest(msg.ID, -32600, "Codex tool interaction is outside an active run")
		}
		return true
	}
	if request && msg.Method == "" && s.privateReadbackLocked(msg.ID) {
		s.receiveReplyLocked(msg, oversized)
		s.mu.Unlock()
		return true
	}
	links := s.recordLinksLocked(msg.Method, notice)
	location := s.locationLocked(notice)
	s.emitLocked(location, &agentdv1.NativeFrame{
		ProtocolFamily: agentdv1.ProtocolFamily_PROTOCOL_FAMILY_CODEX,
		Direction:      agentdv1.FrameDirection_FRAME_DIRECTION_INBOUND,
		FrameType:      kind, RawJson: rawJSON, Truncated: truncated,
	})
	for _, child := range links {
		s.emitChildLocked(location, notice.itemID(), child)
	}
	if msg.Method == "" && request {
		s.receiveReplyLocked(msg, oversized)
	}
	if msg.Method != "" && !request && !oversized {
		s.projectLocked(msg.Method, notice, location, msg.Params)
	}
	s.mu.Unlock()

	switch {
	case msg.Method != "" && request && oversized:
		return s.rejectRequest(msg.ID, -32600, "codex request exceeded the size limit")
	case msg.Method != "" && request:
		return s.handleInteraction(msg, location)
	case msg.Method == "" && !request:
		s.processFailure("codex app-server sent a frame without a method or response ID")
		return false
	}
	return true
}

func (s *session) receiveReplyLocked(msg rpcMessage, oversized bool) {
	id, err := strconv.ParseInt(string(msg.ID), 10, 64)
	if err != nil {
		return
	}
	call, ok := s.calls[id]
	if !ok {
		return
	}
	delete(s.calls, id)
	if oversized {
		msg.localError = errResponseTooLarge
	}
	if msg.Error == nil && msg.localError == nil &&
		(call.method == "thread/start" || call.method == "thread/resume" || call.method == "thread/fork") {
		var result struct {
			Thread threadInfo `json:"thread"`
		}
		if json.Unmarshal(msg.Result, &result) == nil && result.Thread.ID != "" {
			s.nativeID = result.Thread.ID
		}
	}
	call.reply <- msg
}

func (s *session) privateReadbackLocked(id json.RawMessage) bool {
	n, err := strconv.ParseInt(string(id), 10, 64)
	if err != nil {
		return false
	}
	_, private := s.privateReplies[n]
	return private
}
