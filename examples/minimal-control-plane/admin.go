package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type dispatchRequest struct {
	RuntimeID           string `json:"runtime_id"`
	Prompt              string `json:"prompt"`
	MachineID           string `json:"machine_id"`
	Workdir             string `json:"workdir"`
	Model               string `json:"model"`
	NativeSessionHandle string `json:"native_session_handle"`
	UserQuestionsMode   string `json:"user_questions_mode"`
}

type dispatchResponse struct {
	RunID      string `json:"run_id"`
	SessionID  string `json:"session_id"`
	LeaseEpoch int64  `json:"lease_epoch"`
}

type machineView struct {
	*pb.MachineDescriptor
	Mode                    string    `json:"mode"`
	ActiveRunCount          int32     `json:"active_run_count"`
	LastSeen                time.Time `json:"last_seen"`
	Online                  bool      `json:"online"`
	CapabilityBundleVersion string    `json:"capability_bundle_version,omitempty"`
}

type runView struct {
	dispatchResponse
	RuntimeID           string                 `json:"runtime_id"`
	MachineID           string                 `json:"machine_id,omitempty"`
	State               string                 `json:"state"`
	Origin              string                 `json:"origin"`
	CollaborationMode   string                 `json:"collaboration_mode,omitempty"`
	LocalSyncMode       string                 `json:"local_sync_mode,omitempty"`
	Streams             map[string]uint64      `json:"streams"`
	NativeSessionHandle string                 `json:"native_session_handle,omitempty"`
	WorkspaceSummary    *pb.WorkspaceSummary   `json:"workspace_summary,omitempty"`
	FinalSummary        string                 `json:"final_summary,omitempty"`
	Usage               *pb.UsageMetrics       `json:"usage,omitempty"`
	Failure             *pb.FailureDetail      `json:"failure,omitempty"`
	Completion          *pb.CompleteRunRequest `json:"completion,omitempty"`
}

type commandRequest struct {
	Content      string       `json:"content"`
	Mode         string       `json:"mode"`
	Reason       string       `json:"reason"`
	Force        bool         `json:"force_kill"`
	InputID      string       `json:"input_id"`
	Sender       *pb.ActorRef `json:"sender"`
	Instructions string       `json:"instructions"`
	*pb.AnswerInteractionCommand
}

type commandResponse struct {
	CommandID string            `json:"command_id"`
	Result    *pb.CommandResult `json:"result,omitempty"`
}

func (m *minimalCP) handler() http.Handler {
	mux := http.NewServeMux()
	path, handler := agentdv1connect.NewControlPlaneServiceHandler(m)
	mux.Handle(path, handler)
	mux.HandleFunc(agentdv1connect.ControlPlaneServiceAttachProcedure, func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), attachIOKey{}, http.NewResponseController(w))))
	})
	mux.HandleFunc("GET /admin/machines", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, m.machineViews())
	})
	mux.HandleFunc("GET /admin/runs", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, m.runViews())
	})
	mux.HandleFunc("POST /admin/runs", m.adminDispatch)
	mux.HandleFunc("GET /admin/runs/{id}/events", m.adminEvents)
	mux.HandleFunc("POST /admin/runs/{id}/{action}", m.adminCommand)
	mux.HandleFunc("GET /admin/commands/{id}", m.adminReceipt)
	mux.HandleFunc("GET /admin/capabilities", m.adminGetCapabilities)
	mux.HandleFunc("PUT /admin/capabilities", m.adminPutCapabilities)
	return mux
}

func (m *minimalCP) machineViews() []machineView {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]machineView, 0, len(m.machines))
	for _, peer := range m.machines {
		mode := "poll"
		if peer.descriptor.GetHeartbeatOnly() {
			mode = "heartbeat_only"
		} else if peer.attached != nil {
			mode = "attach"
		}
		result = append(result, machineView{
			MachineDescriptor: peer.descriptor, Mode: mode, LastSeen: peer.lastSeen, ActiveRunCount: peer.activeRunCount,
			Online:                  peer.attached != nil || time.Since(peer.lastSeen) < 15*time.Second,
			CapabilityBundleVersion: peer.capabilityBundleVersion,
		})
	}
	slices.SortFunc(result, func(a, b machineView) int { return strings.Compare(a.GetMachineId(), b.GetMachineId()) })
	return result
}

func (m *minimalCP) runViews() []runView {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLeases(time.Now())
	views := make([]runView, 0, len(m.runOrder))
	for _, r := range m.runOrder {
		streams := make(map[string]uint64, len(r.streams))
		for id, stream := range r.streams {
			streams[id] = stream.acked
		}
		view := runView{
			dispatchResponse: r.identity(), RuntimeID: r.spec.GetRuntimeId(), MachineID: r.owner,
			State: r.state.String(), NativeSessionHandle: r.native, Streams: streams, Completion: r.completion,
			Origin: pb.RunOrigin_RUN_ORIGIN_CONTROL_PLANE.String(),
		}
		if local := r.local; local != nil {
			view.RuntimeID, view.Origin = local.GetRuntimeId(), local.GetOrigin().String()
			view.CollaborationMode, view.LocalSyncMode = local.GetCollaborationMode().String(), local.GetLocalSyncMode().String()
			view.WorkspaceSummary, view.FinalSummary = local.GetWorkspaceSummary(), r.finalSummary
			view.Usage, view.Failure = local.GetUsage(), local.GetFailure()
		}
		views = append(views, view)
	}
	return views
}

func (r *runRecord) identity() dispatchResponse {
	if r.local != nil {
		return dispatchResponse{RunID: r.local.GetRunId(), SessionID: r.local.GetSessionId()}
	}
	return dispatchResponse{RunID: r.spec.GetRunId(), SessionID: r.spec.GetSessionId(), LeaseEpoch: r.epoch}
}

func (m *minimalCP) dispatch(in dispatchRequest) (dispatchResponse, error) {
	if strings.TrimSpace(in.RuntimeID) == "" || strings.TrimSpace(in.Prompt) == "" {
		return dispatchResponse{}, invalid("runtime_id and prompt are required")
	}
	if mode := in.UserQuestionsMode; mode != "" && mode != "host" && mode != "unattended" {
		return dispatchResponse{}, invalid("user_questions_mode must be host or unattended")
	}
	spec := &pb.RunSpec{
		RunId: uuid.NewString(), SessionId: uuid.NewString(), InputId: uuid.NewString(),
		RuntimeId: in.RuntimeID, Prompt: in.Prompt, Model: in.Model,
		NativeSessionHandle: in.NativeSessionHandle, UserQuestionsMode: in.UserQuestionsMode,
	}
	if in.Workdir != "" {
		spec.Workspace = &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: in.Workdir}
	}
	r := &runRecord{
		spec: spec, target: in.MachineID, epoch: 1, state: pb.RunState_RUN_STATE_QUEUED,
		streams: make(map[string]*eventStream), native: in.NativeSessionHandle,
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runs[spec.RunId] = r
	m.runOrder = append(m.runOrder, r)
	m.notify()
	return r.identity(), nil
}

func (m *minimalCP) fence(id string) (dispatchResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.runs[id]
	if r == nil {
		return dispatchResponse{}, notFound("run")
	}
	if r.local != nil {
		return dispatchResponse{}, connect.NewError(connect.CodeFailedPrecondition, errors.New("local run has no lease to fence"))
	}
	if r.completion == nil {
		m.retire(r, pb.RunState_RUN_STATE_CANCELLED, pb.FailureCode_FAILURE_CODE_FENCING_REJECTED, "lease fenced by admin")
	}
	return r.identity(), nil
}

func (m *minimalCP) adminDispatch(w http.ResponseWriter, req *http.Request) {
	var in dispatchRequest
	if !readJSON(w, req, &in, false) {
		return
	}
	run, err := m.dispatch(in)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, run)
}

func (m *minimalCP) adminEvents(w http.ResponseWriter, req *http.Request) {
	id := req.PathValue("id")
	m.mu.Lock()
	r := m.runs[id]
	var records []*pb.RecordEnvelope
	if r != nil {
		records = r.records
	}
	m.mu.Unlock()
	if r == nil {
		writeError(w, notFound("run"))
		return
	}
	if req.URL.Query().Get("follow") != "1" {
		result := make([]json.RawMessage, 0, len(records))
		for _, record := range records {
			data, err := eventJSON.Marshal(record)
			if err != nil {
				writeError(w, err)
				return
			}
			result = append(result, data)
		}
		writeJSON(w, http.StatusOK, result)
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	controller := http.NewResponseController(w)
	if err := controller.Flush(); err != nil {
		return
	}
	_ = m.follow(req.Context(), id, func(record *pb.RecordEnvelope) error {
		_ = controller.SetWriteDeadline(time.Now().Add(rpcIOGrace))
		defer func() { _ = controller.SetWriteDeadline(time.Time{}) }()
		if err := writeRecord(w, record); err != nil {
			return err
		}
		return controller.Flush()
	})
}

var eventJSON = protojson.MarshalOptions{UseProtoNames: true}

func writeRecord(w io.Writer, record *pb.RecordEnvelope) error {
	data, err := eventJSON.Marshal(record)
	if err != nil {
		return err
	}
	_, err = w.Write(append(data, '\n'))
	return err
}

func (m *minimalCP) adminCommand(w http.ResponseWriter, req *http.Request) {
	id, action := req.PathValue("id"), req.PathValue("action")
	if action == "fence" {
		run, err := m.fence(id)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, run)
		return
	}
	var input commandRequest
	if !readJSON(w, req, &input, true) {
		return
	}
	cmd, err := buildCommand(action, input)
	if err != nil {
		writeError(w, err)
		return
	}
	cmd.Sender = input.Sender
	commandID, err := m.queueCommand(id, cmd)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, commandResponse{CommandID: commandID})
}

func buildCommand(action string, in commandRequest) (*pb.CommandEnvelope, error) {
	switch action {
	case "steer":
		mode := pb.DeliveryMode_DELIVERY_MODE_NOW
		if name := strings.ToUpper(in.Mode); name != "" {
			value := pb.DeliveryMode_value["DELIVERY_MODE_"+strings.TrimPrefix(name, "DELIVERY_MODE_")]
			mode = pb.DeliveryMode(value)
		}
		if strings.TrimSpace(in.Content) == "" || mode == pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED {
			return nil, invalid("steer requires content and a valid delivery mode")
		}
		return steer(in.Content, mode), nil
	case "compact":
		return compact(in.Instructions), nil
	case "abort":
		return abort(in.Reason), nil
	case "cancel":
		return cancelRun(in.Reason, in.Force), nil
	case "withdraw":
		if in.InputID == "" {
			return nil, invalid("input_id is required")
		}
		return &pb.CommandEnvelope{Command: &pb.CommandEnvelope_Withdraw{Withdraw: &pb.WithdrawCommand{InputId: in.InputID}}}, nil
	case "answer":
		if in.GetRequestId() == "" {
			return nil, invalid("request_id is required")
		}
		return &pb.CommandEnvelope{Command: &pb.CommandEnvelope_AnswerInteraction{AnswerInteraction: in.AnswerInteractionCommand}}, nil
	default:
		return nil, notFound("action")
	}
}

func (m *minimalCP) adminReceipt(w http.ResponseWriter, req *http.Request) {
	id := req.PathValue("id")
	m.mu.Lock()
	cmd := m.commands[id]
	var result *pb.CommandResult
	if cmd != nil {
		result = cmd.result
	}
	m.mu.Unlock()
	if cmd == nil {
		writeError(w, notFound("command"))
		return
	}
	writeJSON(w, http.StatusOK, commandResponse{CommandID: id, Result: result})
}

func (m *minimalCP) adminGetCapabilities(w http.ResponseWriter, _ *http.Request) {
	m.mu.Lock()
	bundle := m.bundle
	m.mu.Unlock()
	data, err := protojson.Marshal(bundle)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, json.RawMessage(data))
}

func (m *minimalCP) adminPutCapabilities(w http.ResponseWriter, req *http.Request) {
	var input json.RawMessage
	if !readJSON(w, req, &input, false) {
		return
	}
	bundle := &pb.CapabilityBundle{}
	if err := protojson.Unmarshal(input, bundle); err != nil {
		writeError(w, invalid("invalid capability bundle: "+err.Error()))
		return
	}
	if bundle.GetUpdatedAt() == nil {
		bundle.UpdatedAt = timestamppb.Now()
	}
	data, err := protojson.Marshal(bundle)
	if err != nil {
		writeError(w, err)
		return
	}
	m.mu.Lock()
	m.bundle = bundle
	m.notify()
	m.mu.Unlock()
	writeJSON(w, http.StatusOK, json.RawMessage(data))
}

func readJSON(w http.ResponseWriter, req *http.Request, out any, optional bool) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1<<20))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(out)
	if optional && errors.Is(err, io.EOF) {
		return true
	}
	if err == nil {
		if err = decoder.Decode(new(json.RawMessage)); errors.Is(err, io.EOF) {
			return true
		}
		err = errors.New("expected one JSON object")
	}
	writeError(w, invalid("invalid body: "+err.Error()))
	return false
}

func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument:
		status = http.StatusBadRequest
	case connect.CodeNotFound:
		status = http.StatusNotFound
	case connect.CodeAlreadyExists, connect.CodeFailedPrecondition:
		status = http.StatusConflict
	}
	writeJSON(w, status, struct {
		Error string `json:"error"`
	}{Error: err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
