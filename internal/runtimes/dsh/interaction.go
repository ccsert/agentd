package dsh

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type question struct {
	ID, Question, Detail string
	Options              []struct{ Label string }
	MultiSelect          bool
}

type answer struct {
	ID       string   `json:"id"`
	Selected []string `json:"selected"`
	Custom   string   `json:"custom,omitempty"`
}

type interaction struct {
	wire                      json.RawMessage
	nativeID, session, prompt string
	questions                 []question
	answers                   []answer
	deadline                  time.Time
}

func (s *session) respond(i *interaction, result any) {
	s.send(struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  any             `json:"result"`
	}{"2.0", i.wire, result})
}

func (s *session) interact(f frame) {
	p := f.Params
	i := &interaction{wire: f.ID, nativeID: p.RequestID, session: p.SessionID}
	switch f.Method {
	case "approval/request":
		if p.ToolName == "" {
			s.fail("missing DSH approval tool")
			return
		}
		i.prompt = strings.TrimSpace(p.ToolName + "\n" + p.Reason)
		if s.approval == "auto" {
			s.respond(i, map[string]string{"outcome": "allowed-once"})
			return
		}
	case "user-question/ask":
		if len(p.Questions) == 0 {
			s.fail("missing DSH questions")
			return
		}
		i.questions = p.Questions
	default:
		s.fail("unsupported DSH SDK callback")
		return
	}
	if s.questions == "unattended" || len(i.questions) > 0 && s.questions != "host" {
		s.deny(i)
		id := uuid.NewString()
		s.pending[id] = i
		s.controlFor(i.session, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: "DSH interaction denied by unattended policy"})
		s.resolve(id, "denied")
		return
	}
	s.ask(i)
}

func (s *session) ask(i *interaction) {
	id := uuid.NewString()
	s.pending[id] = i
	req := &pb.InteractionRequest{RequestId: id, Kind: "approval", Prompt: i.prompt}
	if len(i.questions) > 0 {
		q := i.questions[len(i.answers)]
		req.Kind, req.Prompt = "question", strings.TrimSpace(q.Question+"\n"+q.Detail)
		req.AllowFreeText, req.AllowMultiSelect = true, q.MultiSelect
		for _, opt := range q.Options {
			req.Options = append(req.Options, opt.Label)
		}
	}
	if s.ttl > 0 {
		i.deadline = time.Now().Add(s.ttl)
		req.ExpiresAt = timestamppb.New(i.deadline)
	}
	s.controlFor(i.session, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, RunState: pb.RunState_RUN_STATE_WAITING_INTERACTION, Interaction: req})
}

func (s *session) resolve(id, reason string) {
	i := s.pending[id]
	delete(s.pending, id)
	s.controlFor(i.session, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED, Interaction: &pb.InteractionRequest{RequestId: id}, Message: reason})
}

func (s *session) deny(i *interaction) {
	if len(i.questions) > 0 {
		s.respond(i, map[string]bool{"cancelled": true})
		return
	}
	s.respond(i, map[string]string{"outcome": "rejected"})
}

func (s *session) expire(now time.Time) {
	if s.hostDeadline {
		return
	}
	for id, i := range s.pending {
		if !i.deadline.IsZero() && !now.Before(i.deadline) {
			s.deny(i)
			s.resolve(id, "expired")
		}
	}
}

func (s *session) answer(cmd *pb.AnswerInteractionCommand) error {
	id := cmd.GetRequestId()
	i := s.pending[id]
	if i == nil {
		return errors.New("DSH interaction no longer pending")
	}
	if !cmd.GetApproved() && cmd.GetAnswerText() == "" && len(cmd.GetSelectedOptions()) == 0 {
		s.deny(i)
		s.resolve(id, "denied")
		return nil
	}
	if !i.deadline.IsZero() && !time.Now().Before(i.deadline) {
		return errors.New("DSH interaction expired")
	}
	if len(i.questions) == 0 {
		if !cmd.GetApproved() {
			return errors.New("DSH approval requires an explicit decision")
		}
		s.respond(i, map[string]string{"outcome": "allowed-once"})
	} else {
		q := i.questions[len(i.answers)]
		selected := append([]string{}, cmd.GetSelectedOptions()...)
		if !q.MultiSelect && (len(selected) > 1 || len(selected) > 0 && cmd.GetAnswerText() != "") {
			return errors.New("DSH expects one answer")
		}
		for _, label := range selected {
			if !slices.ContainsFunc(q.Options, func(opt struct{ Label string }) bool { return opt.Label == label }) {
				return errors.New("unknown DSH option")
			}
		}
		i.answers = append(i.answers, answer{q.ID, selected, cmd.GetAnswerText()})
		if len(i.answers) < len(i.questions) {
			s.resolve(id, "answered")
			s.ask(i)
			return nil
		}
		s.respond(i, map[string][]answer{"answers": i.answers})
	}
	s.resolve(id, "answered")
	return nil
}
