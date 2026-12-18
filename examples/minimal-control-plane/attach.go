package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type attachment struct {
	heartbeat chan *pb.HeartbeatResponse
	reply     chan *pb.AttachResponse
}

type attachIOKey struct{}

func (m *minimalCP) Attach(ctx context.Context, stream *connect.BidiStream[pb.AttachRequest, pb.AttachResponse]) error {
	if m.pollOnly {
		return connect.NewError(connect.CodeUnimplemented, errors.New("Attach is disabled in polling mode"))
	}
	// Deadlines bound the initial handshake and unblock the read side when the
	// writer exits. Connect allows one reader and one writer concurrently.
	ioControl, _ := ctx.Value(attachIOKey{}).(*http.ResponseController)
	if ioControl != nil {
		_ = ioControl.SetReadDeadline(time.Now().Add(rpcIOGrace))
	}
	first, err := stream.Receive()
	if err != nil {
		return attachReceiveError(err)
	}
	id := first.GetMachineId()
	if !validAttachHeartbeat(id, first.GetHeartbeat()) {
		return invalid("initial Attach message must be a heartbeat for the machine")
	}

	conn := &attachment{heartbeat: make(chan *pb.HeartbeatResponse, 1), reply: make(chan *pb.AttachResponse)}
	m.mu.Lock()
	peer := m.machines[id]
	if peer == nil || peer.descriptor.GetHeartbeatOnly() || peer.attached != nil {
		m.mu.Unlock()
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("Attach requires a registered machine without an active stream"))
	}
	heartbeat := m.heartbeat(id, first.GetHeartbeat())
	peer.attached = conn
	m.notify()
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		peer.attached = nil
		m.notify()
		m.mu.Unlock()
	}()
	if ioControl != nil {
		_ = ioControl.SetReadDeadline(time.Time{})
	}

	send := func(msg *pb.AttachResponse) error {
		if ioControl != nil {
			_ = ioControl.SetWriteDeadline(time.Now().Add(rpcIOGrace))
			defer func() { _ = ioControl.SetWriteDeadline(time.Time{}) }()
		}
		return stream.Send(msg)
	}
	if err := send(heartbeatFrame(heartbeat)); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var sendErr error
	wg.Go(func() {
		sendErr = m.sendAttach(ctx, peer, conn, send)
		cancel()
		if ioControl != nil {
			_ = ioControl.SetReadDeadline(time.Now())
		}
	})
	reqErr := m.receiveAttach(ctx, id, conn, stream)
	cancel()
	wg.Wait()
	if sendErr != nil && !errors.Is(sendErr, context.Canceled) {
		return sendErr
	}
	return reqErr
}

func (m *minimalCP) receiveAttach(ctx context.Context, id string, conn *attachment, stream *connect.BidiStream[pb.AttachRequest, pb.AttachResponse]) error {
	for {
		req, err := stream.Receive()
		if err != nil {
			return attachReceiveError(err)
		}
		if req.GetMachineId() != id {
			return invalid("machine_id changed during Attach")
		}
		var reply *pb.AttachResponse
		switch msg := req.GetMessage().(type) {
		case *pb.AttachRequest_Heartbeat:
			if !validAttachHeartbeat(id, msg.Heartbeat) {
				return invalid("heartbeat machine_id does not match Attach")
			}
			m.mu.Lock()
			hb := m.heartbeat(id, msg.Heartbeat)
			m.mu.Unlock()
			select {
			case conn.heartbeat <- hb:
			default:
			}
		case *pb.AttachRequest_CommandResult:
			m.ack(id, msg.CommandResult)
		case *pb.AttachRequest_PushEvents:
			if msg.PushEvents == nil || !matchesMachine(id, msg.PushEvents.GetMachineId()) {
				return invalid("WAL machine_id does not match Attach")
			}
			msg.PushEvents.MachineId = id
			resp, err := m.pushEvents(msg.PushEvents)
			if err != nil {
				return err
			}
			reply = &pb.AttachResponse{Message: &pb.AttachResponse_EventsAck{EventsAck: resp}}
		case *pb.AttachRequest_CompleteRun:
			if msg.CompleteRun == nil || !matchesMachine(id, msg.CompleteRun.GetMachineId()) {
				return invalid("completion machine_id does not match Attach")
			}
			msg.CompleteRun.MachineId = id
			resp, err := m.completeRun(msg.CompleteRun)
			if err != nil {
				return err
			}
			reply = &pb.AttachResponse{Message: &pb.AttachResponse_CompleteAck{CompleteAck: resp}}
		default:
			return invalid("Attach message is required")
		}
		if reply != nil {
			select {
			case conn.reply <- reply:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

func (m *minimalCP) sendAttach(ctx context.Context, peer *machine, conn *attachment, send func(*pb.AttachResponse) error) error {
	for ctx.Err() == nil {
		m.mu.Lock()
		now := time.Now()
		m.expireLeases(now)
		runs := m.assign(peer, conn, max(1, int(peer.descriptor.GetMaxConcurrentRuns())), now)
		var commands []*pb.CommandEnvelope
		for _, r := range m.runOrder {
			if m.canCommand(r, peer.descriptor.GetMachineId(), now) {
				commands = append(commands, r.pendingCommands(conn)...)
			}
		}
		changed := m.changed
		m.mu.Unlock()
		for _, r := range runs {
			if err := send(&pb.AttachResponse{Message: &pb.AttachResponse_AssignRun{AssignRun: r}}); err != nil {
				return err
			}
		}
		for _, cmd := range commands {
			if err := send(&pb.AttachResponse{Message: &pb.AttachResponse_Command{Command: cmd}}); err != nil {
				return err
			}
		}
		var msg *pb.AttachResponse
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		case hb := <-conn.heartbeat:
			msg = heartbeatFrame(hb)
		case msg = <-conn.reply:
		}
		if msg != nil {
			if err := send(msg); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func heartbeatFrame(hb *pb.HeartbeatResponse) *pb.AttachResponse {
	return &pb.AttachResponse{Message: &pb.AttachResponse_Heartbeat{Heartbeat: hb}}
}

func validAttachHeartbeat(id string, hb *pb.HeartbeatRequest) bool {
	return id != "" && hb != nil && matchesMachine(id, hb.GetMachineId())
}

func matchesMachine(bound, claimed string) bool {
	return claimed == "" || claimed == bound
}

func attachReceiveError(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}
