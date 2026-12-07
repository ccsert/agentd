package chaos_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	acpdriver "agentd.dev/agentd/internal/runtimes/acp"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/proto"
)

const chaosACPAddress = "AGENTD_CHAOS_ACP_CONTROL"

func TestChaos5SteerTurnEndRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv(chaosACPAddress, listener.Addr().String())
	k, st := newIsolationKernel(t, ctx, acpdriver.New(acpdriver.Spec{
		ID: "chaos-acp", Executable: os.Args[0], Args: []string{"-test.run=^TestChaosACPAgentHelper$"},
	}))
	run, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "chaos-acp"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	deadline, _ := ctx.Deadline()
	if err := listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	control, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if err := control.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	ready := bufio.NewReader(control)

	wal := isolationWAL{streamID: run.GetStreamId()}
	evidence := make([]steerRaceResult, 0, 22)
	for i := range 22 {
		schedule := "race"
		switch i {
		case 0:
			schedule = "inject-first"
		case 1:
			schedule = "finish-first"
		}
		evidence = append(evidence, raceSteer(t, ctx, k, st, run.GetRunId(), &wal, control, ready, i, schedule))
	}

	result, err := k.CancelRun(ctx, run.GetRunId(), "finish-chaos-steer", "fixture finished", false)
	if err != nil || !result.GetAccepted() {
		t.Fatalf("close ACP run: %v, %v", result, err)
	}
	assertSteerEvidence(t, ctx, st, run.GetStreamId(), evidence)
}

type steerRaceResult struct {
	head, now, after string
	injected         bool
}

type isolationReceipt struct {
	result *pb.CommandResult
	err    error
}

func raceSteer(t *testing.T, ctx context.Context, k *core.Kernel, st *sqlite.Store, runID string, wal *isolationWAL, control net.Conn, ready *bufio.Reader, i int, schedule string) steerRaceResult {
	t.Helper()
	head := fmt.Sprintf("hold/%s/%02d", schedule, i)
	now, after := fmt.Sprintf("steer-%02d", i), fmt.Sprintf("next-%02d", i)
	deliver := func(id string, mode pb.DeliveryMode) isolationReceipt {
		res, err := k.DeliverInput(ctx, runID, "command-"+id, nil, &pb.DeliverInputCommand{InputId: id, Content: id, Mode: mode})
		return isolationReceipt{res, err}
	}
	const nowMode, afterMode = pb.DeliveryMode_DELIVERY_MODE_NOW, pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN
	if receipt := deliver(head, afterMode); receipt.err != nil || receipt.result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("start %s: %v, %v", head, receipt.result, receipt.err)
	}
	wal.wait(t, ctx, st, "ACP prompt "+head, func(rec *pb.RecordEnvelope) bool {
		return rec.GetSemanticEvent().GetText() == "prompt:"+head
	})

	nowDone := make(chan isolationReceipt, 1)
	afterDone := make(chan isolationReceipt, 1)
	go func() { nowDone <- deliver(now, nowMode) }()
	// The steer has crossed the real stdio boundary. Release turn completion
	// while the queued input caller contends with the in-flight command.
	if msg, err := ready.ReadString('\n'); err != nil || msg != now+"\n" {
		t.Fatalf("wait for ACP steer %s: %q (%v)", now, msg, err)
	}
	afterReady := make(chan struct{})
	go func() {
		close(afterReady)
		afterDone <- deliver(after, afterMode)
	}()
	<-afterReady
	if _, err := control.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}

	nowReceipt, afterReceipt := <-nowDone, <-afterDone
	injected := nowReceipt.result.GetDeliveryStatus() == pb.DeliveryStatus_DELIVERY_STATUS_INJECTED
	if nowReceipt.err != nil || nowReceipt.result.GetAccepted() != injected ||
		(!injected && nowReceipt.result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN) {
		t.Fatalf("%s: invalid NOW receipt: %v, %v", head, nowReceipt.result, nowReceipt.err)
	}
	if (schedule == "inject-first" && !injected) || (schedule == "finish-first" && injected) {
		t.Fatalf("%s: unexpected NOW receipt for forced ordering: %v", head, nowReceipt.result)
	}
	status := afterReceipt.result.GetDeliveryStatus()
	if afterReceipt.err != nil || !afterReceipt.result.GetAccepted() ||
		(status != pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL && status != pb.DeliveryStatus_DELIVERY_STATUS_STARTED) {
		t.Fatalf("%s: invalid AFTER_TURN receipt: %v, %v", head, afterReceipt.result, afterReceipt.err)
	}
	if schedule == "inject-first" {
		if status != pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL {
			t.Fatalf("%s: expected AFTER_TURN to queue while the original turn is held: %v", head, afterReceipt.result)
		}
		if _, err := control.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
	}

	wal.wait(t, ctx, st, "completion of "+after, func(rec *pb.RecordEnvelope) bool {
		ev := rec.GetControlEvent()
		if ev.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED || ev.GetInputId() != after {
			return false
		}
		if ev.GetFailure() != nil {
			t.Fatalf("ACP prompt %s failed: %v", after, ev.GetFailure())
		}
		return true
	})
	for _, replay := range []struct {
		id   string
		mode pb.DeliveryMode
		want *pb.CommandResult
	}{{now, nowMode, nowReceipt.result}, {after, afterMode, afterReceipt.result}} {
		got := deliver(replay.id, replay.mode)
		if got.err != nil || !proto.Equal(got.result, replay.want) {
			t.Fatalf("replay %s: %v (%v), want %v", replay.id, got.result, got.err, replay.want)
		}
	}
	return steerRaceResult{head: head, now: now, after: after, injected: injected}
}

func assertSteerEvidence(t *testing.T, ctx context.Context, st *sqlite.Store, streamID string, evidence []steerRaceResult) {
	t.Helper()
	prompts := make(map[string]int)
	injections := make(map[string][]string)
	for after := uint64(0); ; {
		recs, err := st.ListRecordsAfter(ctx, streamID, after, 100)
		if err != nil {
			t.Fatal(err)
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			after = r.GetSeq()
			ev := r.GetSemanticEvent()
			if ev.GetKind() != pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
				continue
			}
			text := ev.GetText()
			if input, ok := strings.CutPrefix(text, "prompt:"); ok {
				prompts[input]++
			}
			if injection, ok := strings.CutPrefix(text, "injected:"); ok {
				input, target, _ := strings.Cut(injection, ":")
				injections[input] = append(injections[input], target)
			}
		}
	}
	for _, e := range evidence {
		if prompts[e.head] != 1 || prompts[e.after] != 1 || prompts[e.now] != 0 {
			t.Errorf("%s: agent prompt counts (head, AFTER_TURN, NOW) = (%d, %d, %d)", e.head, prompts[e.head], prompts[e.after], prompts[e.now])
		}
		targets := injections[e.now]
		if e.injected && (len(targets) != 1 || targets[0] != e.head) || !e.injected && len(targets) != 0 {
			t.Errorf("%s: NOW receipt injected=%v, actual injection targets=%q", e.head, e.injected, targets)
		}
	}
}

type chaosACPTurn struct {
	input    string
	released chan struct{}
	injected chan struct{}
	finished chan struct{}
}

type chaosACPAgent struct {
	acp.Agent
	control net.Conn
	conn    *acp.AgentSideConnection
	ready   chan struct{}
	mu      sync.Mutex
	active  *chaosACPTurn
}

func TestChaosACPAgentHelper(t *testing.T) {
	addr := os.Getenv(chaosACPAddress)
	if addr == "" {
		return
	}
	control, err := net.DialTimeout("tcp4", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	agent := &chaosACPAgent{control: control, ready: make(chan struct{})}
	agent.conn = acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	close(agent.ready)
	<-agent.conn.Done()
	_ = control.Close()
	os.Exit(0)
}

func (*chaosACPAgent) Initialize(context.Context, acp.InitializeRequest) (acp.InitializeResponse, error) {
	return acp.InitializeResponse{
		ProtocolVersion: acp.ProtocolVersionNumber,
		Meta:            acp.Meta{"steering": json.RawMessage(`{"supported":true}`)},
	}, nil
}

func (*chaosACPAgent) NewSession(context.Context, acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	return acp.NewSessionResponse{SessionId: "chaos-agent-session"}, nil
}

func (*chaosACPAgent) Cancel(context.Context, acp.CancelNotification) error { return nil }

func (a *chaosACPAgent) Prompt(ctx context.Context, req acp.PromptRequest) (acp.PromptResponse, error) {
	turn := &chaosACPTurn{input: req.Prompt[0].Text.Text, released: make(chan struct{}), injected: make(chan struct{}), finished: make(chan struct{})}
	a.mu.Lock()
	a.active = turn
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.active = nil
		close(turn.finished)
		a.mu.Unlock()
	}()
	if err := a.emit(ctx, req.SessionId, "prompt:"+turn.input); err != nil {
		return acp.PromptResponse{}, err
	}
	if strings.HasPrefix(turn.input, "hold/") {
		if err := a.readRelease(); err != nil {
			return acp.PromptResponse{}, err
		}
		close(turn.released)
		if strings.HasPrefix(turn.input, "hold/inject-first/") {
			select {
			case <-turn.injected:
			case <-ctx.Done():
				return acp.PromptResponse{}, ctx.Err()
			}
			// Keep the turn active until the parent has checked the queue receipt.
			if err := a.readRelease(); err != nil {
				return acp.PromptResponse{}, err
			}
		}
	}
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

func (a *chaosACPAgent) readRelease() error {
	_, err := io.ReadFull(a.control, make([]byte, 1))
	return err
}

func (a *chaosACPAgent) HandleExtensionMethod(ctx context.Context, method string, raw json.RawMessage) (any, error) {
	if method != "_session/steering" {
		return nil, acp.NewMethodNotFound(method)
	}
	var req acp.PromptRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	if string(req.Meta["steering"]) != `{"idleBehavior":"promptRequired"}` {
		return nil, errors.New("steer must require a prompt when idle")
	}
	input := req.Prompt[0].Text.Text
	a.mu.Lock()
	turn := a.active
	a.mu.Unlock()
	if turn != nil && strings.HasPrefix(turn.input, "hold/") {
		if _, err := fmt.Fprintln(a.control, input); err != nil {
			return nil, err
		}
		gate := turn.released
		if strings.HasPrefix(turn.input, "hold/finish-first/") {
			gate = turn.finished
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.active == nil {
		return json.RawMessage(`{"outcome":"promptRequired","reason":"noRunningTurn"}`), nil
	}
	if err := a.emit(ctx, req.SessionId, "injected:"+input+":"+a.active.input); err != nil {
		return nil, err
	}
	if strings.HasPrefix(a.active.input, "hold/inject-first/") {
		close(a.active.injected)
	}
	return json.RawMessage(`{"outcome":"injected"}`), nil
}

func (a *chaosACPAgent) emit(ctx context.Context, id acp.SessionId, text string) error {
	<-a.ready
	return a.conn.SessionUpdate(ctx, acp.SessionNotification{SessionId: id, Update: acp.UpdateAgentMessageText(text)})
}
