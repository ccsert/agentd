package cli

import (
	"context"
	"fmt"

	"agentd.dev/agentd/internal/config"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newWatchCmd(flags *globalFlags) *cobra.Command {
	var req agentdv1.SubscribeEventsRequest
	var revealSecrets bool
	cmd := &cobra.Command{
		Use:   "watch [run-id]",
		Short: "Replay and follow records from a local run or stream",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			runID := req.GetRunId()
			if len(args) == 1 {
				if runID != "" {
					return fmt.Errorf("%s", flags.language().text("provide the run ID once", "请只指定一次任务 ID"))
				}
				runID = args[0]
			}
			if (runID == "") == (req.GetStreamId() == "") {
				return fmt.Errorf("%s", flags.language().text("provide exactly one run ID or --stream", "请指定一个任务 ID 或使用 --stream"))
			}
			renderer := &recordRenderer{out: cmd.OutOrStdout(), jsonOut: flags.jsonOut, ui: flags.outputUI(cmd)}
			if revealSecrets {
				cfg, err := config.Load(flags.profile, flags.configPath)
				if err != nil {
					return err
				}
				renderer.revealVault = &cfg
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			ctx, cancel := interruptContext(cmd)
			defer cancel()
			return streamEvents(ctx, client, &agentdv1.SubscribeEventsRequest{
				RunId: runID, StreamId: req.GetStreamId(), AfterSeq: req.GetAfterSeq(), Follow: req.GetFollow(),
			}, renderer, "", false)
		},
	}
	cmd.Flags().StringVar(&req.RunId, "run", "", "run ID")
	cmd.Flags().StringVar(&req.StreamId, "stream", "", "stream ID")
	cmd.Flags().Uint64Var(&req.AfterSeq, "after-seq", 0, "start after this sequence number")
	cmd.Flags().BoolVar(&req.Follow, "follow", true, "follow live records after replay")
	cmd.Flags().BoolVar(&revealSecrets, "reveal-secrets", false, "reveal locally stored secret values in the output")
	return cmd
}

func streamEvents(ctx context.Context, client agentdv1connect.DaemonServiceClient, req *agentdv1.SubscribeEventsRequest, renderer *recordRenderer, initialInput string, failTerminal bool) error {
	_, err := streamRunEvents(ctx, client, req, renderer, initialInput, failTerminal)
	return err
}

func streamRunEvents(ctx context.Context, client agentdv1connect.DaemonServiceClient, req *agentdv1.SubscribeEventsRequest, renderer *recordRenderer, initialInput string, failTerminal bool) (ended bool, err error) {
	defer func() {
		if flushErr := renderer.finishLine(); err == nil {
			err = flushErr
		}
	}()
	stream, err := client.SubscribeEvents(ctx, connect.NewRequest(req))
	if err != nil {
		return false, subscriptionError(ctx, err)
	}
	defer func() { _ = stream.Close() }()

	var initialTurn string
	for stream.Receive() {
		rec := stream.Msg().GetRecord()
		if rec == nil {
			continue
		}
		if err := renderer.record(rec); err != nil {
			return false, err
		}
		event := rec.GetControlEvent()
		switch event.GetKind() {
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
			if failTerminal && event.GetFailure() != nil {
				return true, fmt.Errorf("run %s: %s", req.GetRunId(), failureLabel(event.GetFailure()))
			}
			return true, nil
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED:
			if initialInput != "" && initialTurn == "" && len(rec.GetAgentPath()) == 0 &&
				(event.GetInputId() == "" || event.GetInputId() == initialInput) {
				initialTurn = rec.GetTurnId()
			}
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
			if initialInput == "" || len(rec.GetAgentPath()) != 0 {
				continue
			}
			if id := event.GetInputId(); id != "" && id != initialInput {
				continue
			}
			if initialTurn != "" && rec.GetTurnId() != "" && rec.GetTurnId() != initialTurn {
				continue
			}
			if event.GetFailure() != nil {
				return true, fmt.Errorf("initial turn of run %s: %s", req.GetRunId(), failureLabel(event.GetFailure()))
			}
			return true, nil
		}
	}
	return false, subscriptionError(ctx, stream.Err())
}

func subscriptionError(ctx context.Context, err error) error {
	if err == nil || ctx.Err() == context.Canceled {
		return nil
	}
	return fmt.Errorf("subscribe to daemon events: %w", err)
}
