package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/vault"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

type runControls struct {
	client agentdv1connect.DaemonServiceClient
	runID  string
	sender *agentdv1.ActorRef
}

func (c runControls) deliver(ctx context.Context, content string, mode agentdv1.DeliveryMode, commandID, inputID string) (*agentdv1.CommandResult, string, error) {
	commandID, err := idOrNew(commandID)
	if err != nil {
		return nil, "", err
	}
	inputID, err = idOrNew(inputID)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.client.DeliverInput(ctx, connect.NewRequest(&agentdv1.DeliverInputRequest{
		RunId: c.runID, CommandId: commandID, Sender: c.sender,
		Input: &agentdv1.DeliverInputCommand{InputId: inputID, Content: content, Mode: mode},
	}))
	if err != nil {
		return nil, inputID, fmt.Errorf("deliver input: %w", err)
	}
	return resp.Msg.GetResult(), inputID, nil
}

func (c runControls) abort(ctx context.Context, reason, commandID string) (*agentdv1.CommandResult, error) {
	commandID, err := idOrNew(commandID)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.AbortRun(ctx, connect.NewRequest(&agentdv1.AbortRunRequest{
		RunId: c.runID, CommandId: commandID, Reason: reason,
	}))
	if err != nil {
		return nil, fmt.Errorf("abort run: %w", err)
	}
	return resp.Msg.GetResult(), nil
}

func (c runControls) cancel(ctx context.Context, reason, commandID string, forceKill, completeIfIdle bool) (*agentdv1.CommandResult, error) {
	commandID, err := idOrNew(commandID)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.CancelRun(ctx, connect.NewRequest(&agentdv1.CancelRunRequest{
		RunId: c.runID, CommandId: commandID, Reason: reason,
		ForceKill: forceKill, CompleteIfIdle: completeIfIdle,
	}))
	if err != nil {
		return nil, fmt.Errorf("cancel run: %w", err)
	}
	return resp.Msg.GetResult(), nil
}

func (c runControls) compact(ctx context.Context, instructions, commandID string) (*agentdv1.CommandResult, error) {
	commandID, err := idOrNew(commandID)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.CompactRun(ctx, connect.NewRequest(&agentdv1.CompactRunRequest{
		RunId: c.runID, CommandId: commandID, Instructions: instructions,
	}))
	if err != nil {
		return nil, fmt.Errorf("compact run: %w", err)
	}
	return resp.Msg.GetResult(), nil
}

func (c runControls) withdraw(ctx context.Context, inputID, commandID string) (*agentdv1.CommandResult, error) {
	commandID, err := idOrNew(commandID)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.WithdrawInput(ctx, connect.NewRequest(&agentdv1.WithdrawInputRequest{
		RunId: c.runID, CommandId: commandID, InputId: inputID,
	}))
	if err != nil {
		return nil, fmt.Errorf("withdraw input: %w", err)
	}
	return resp.Msg.GetResult(), nil
}

func (c runControls) answer(ctx context.Context, answer *agentdv1.AnswerInteractionCommand, commandID string) (*agentdv1.CommandResult, error) {
	commandID, err := idOrNew(commandID)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.AnswerInteraction(ctx, connect.NewRequest(&agentdv1.AnswerInteractionRequest{
		RunId: c.runID, CommandId: commandID, Sender: c.sender, Answer: answer,
	}))
	if err != nil {
		return nil, fmt.Errorf("answer interaction: %w", err)
	}
	return resp.Msg.GetResult(), nil
}

var deliveryModes = map[string]agentdv1.DeliveryMode{
	"now":        agentdv1.DeliveryMode_DELIVERY_MODE_NOW,
	"after_turn": agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	"when_idle":  agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	"interrupt":  agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT,
}

func newSteerCmd(flags *globalFlags) *cobra.Command {
	var runFlag, messageFlag, modeFlag, inputID, commandID, actor string
	var autoVaultSecrets bool
	cmd := &cobra.Command{
		Use:   "steer [run-id] [message...]",
		Short: "Deliver input to a local run",
		RunE: func(cmd *cobra.Command, args []string) error {
			runID, message := runFlag, messageFlag
			if !cmd.Flags().Changed("run") && len(args) > 0 {
				runID, args = args[0], args[1:]
			}
			if len(args) > 0 {
				if cmd.Flags().Changed("message") {
					return fmt.Errorf("provide the message once, via --message or positional arguments")
				}
				message = strings.Join(args, " ")
			}
			if strings.TrimSpace(runID) == "" || strings.TrimSpace(message) == "" {
				return fmt.Errorf("a run ID and message are required")
			}
			mode, ok := deliveryModes[modeFlag]
			if !ok {
				return fmt.Errorf("invalid --mode %q (want now, after_turn, when_idle, or interrupt)", modeFlag)
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			if autoVaultSecrets {
				cfg, err := config.Load(flags.profile, flags.configPath)
				if err != nil {
					return err
				}
				tokenized, _, _, err := vault.TokenizeText(cfg, message, true)
				if err != nil {
					return fmt.Errorf("tokenize steer input: %w", err)
				}
				message = tokenized
			}
			controls := runControls{client: client, runID: runID, sender: cliActor(actor)}
			result, sentInput, err := controls.deliver(cmd.Context(), message, mode, commandID, inputID)
			if err != nil {
				return err
			}
			return reportReceipt(cmd.OutOrStdout(), flags.jsonOut, result, sentInput)
		},
	}
	f := cmd.Flags()
	f.StringVar(&runFlag, "run", "", "run ID")
	f.StringVar(&messageFlag, "message", "", "input text")
	f.StringVar(&modeFlag, "mode", "now", "delivery mode: now | after_turn | when_idle | interrupt")
	f.StringVar(&inputID, "input-id", "", "input ID (default: generated UUIDv7)")
	f.StringVar(&commandID, "command-id", "", "command ID (default: generated UUIDv7)")
	f.StringVar(&actor, "actor", "", "actor ID for input attribution")
	f.BoolVar(&autoVaultSecrets, "auto-vault-secrets", false, "store recognized secrets and replace them with placeholders before sending input")
	return cmd
}

func newAbortCmd(flags *globalFlags) *cobra.Command {
	var reason string
	cmd := newControlCmd(flags, "abort <run-id>", "Abort the active turn of a local run", 1,
		func(ctx context.Context, controls runControls, commandID string, _ []string) (*agentdv1.CommandResult, error) {
			return controls.abort(ctx, reason, commandID)
		})
	cmd.Flags().StringVar(&reason, "reason", "", "reason for aborting the turn")
	return cmd
}

func newCancelCmd(flags *globalFlags) *cobra.Command {
	var reason string
	var force, completeIfIdle bool
	cmd := newControlCmd(flags, "cancel <run-id>", "Stop or gracefully close an active local run", 1,
		func(ctx context.Context, controls runControls, commandID string, _ []string) (*agentdv1.CommandResult, error) {
			return controls.cancel(ctx, reason, commandID, force, completeIfIdle)
		})
	cmd.Flags().StringVar(&reason, "reason", "", "reason for stopping the run")
	cmd.Flags().BoolVar(&force, "force", false, "force-kill the runtime process group")
	cmd.Flags().BoolVar(&completeIfIdle, "complete-if-idle", false, "close an idle session cleanly preserving its last turn outcome")
	cmd.MarkFlagsMutuallyExclusive("force", "complete-if-idle")
	return cmd
}

func newCompactCmd(flags *globalFlags) *cobra.Command {
	var instructions string
	cmd := newControlCmd(flags, "compact <run-id>", "Request native context compaction for an active run", 1,
		func(ctx context.Context, controls runControls, commandID string, _ []string) (*agentdv1.CommandResult, error) {
			return controls.compact(ctx, instructions, commandID)
		})
	cmd.Flags().StringVar(&instructions, "instructions", "", "optional instructions for context compaction")
	return cmd
}

func newWithdrawCmd(flags *globalFlags) *cobra.Command {
	return newControlCmd(flags, "withdraw <run-id> <input-id>", "Withdraw queued input from a local run", 2,
		func(ctx context.Context, controls runControls, commandID string, args []string) (*agentdv1.CommandResult, error) {
			if strings.TrimSpace(args[1]) == "" {
				return nil, fmt.Errorf("input ID is required")
			}
			return controls.withdraw(ctx, args[1], commandID)
		})
}

func newAnswerCmd(flags *globalFlags) *cobra.Command {
	var approve, deny bool
	var text, actor string
	var options []string
	cmd := newControlCmd(flags, "answer <run-id> <request-id>", "Answer an interaction request from a local run", 2,
		func(ctx context.Context, controls runControls, commandID string, args []string) (*agentdv1.CommandResult, error) {
			if strings.TrimSpace(args[1]) == "" {
				return nil, fmt.Errorf("request ID is required")
			}
			if !approve && !deny && text == "" && len(options) == 0 {
				return nil, fmt.Errorf("provide --approve, --deny, --text, or --option")
			}
			controls.sender = cliActor(actor)
			return controls.answer(ctx, &agentdv1.AnswerInteractionCommand{
				RequestId: args[1], Approved: approve, AnswerText: text, SelectedOptions: options,
			}, commandID)
		})
	f := cmd.Flags()
	f.BoolVar(&approve, "approve", false, "approve the request")
	f.BoolVar(&deny, "deny", false, "deny the request")
	f.StringVar(&text, "text", "", "free-text answer")
	f.StringArrayVar(&options, "option", nil, "select an option (repeatable)")
	f.StringVar(&actor, "actor", "", "actor ID for answer attribution")
	cmd.MarkFlagsMutuallyExclusive("approve", "deny")
	return cmd
}

func newControlCmd(flags *globalFlags, use, short string, argc int, invoke func(context.Context, runControls, string, []string) (*agentdv1.CommandResult, error)) *cobra.Command {
	var commandID string
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.ExactArgs(argc),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(args[0]) == "" {
				return fmt.Errorf("run ID is required")
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			result, err := invoke(cmd.Context(), runControls{client: client, runID: args[0]}, commandID, args)
			if err != nil {
				return err
			}
			return reportReceipt(cmd.OutOrStdout(), flags.jsonOut, result, "")
		},
	}
	cmd.Flags().StringVar(&commandID, "command-id", "", "command ID (default: generated UUIDv7)")
	return cmd
}

func reportReceipt(out io.Writer, jsonOut bool, result *agentdv1.CommandResult, inputID string) error {
	if result == nil {
		return fmt.Errorf("daemon returned no command receipt")
	}
	if jsonOut {
		if err := writeJSONReceipt(out, result, inputID); err != nil {
			return err
		}
	} else if err := writeHumanReceipt(out, result, inputID); err != nil {
		return err
	}
	status := deliveryStatus(result)
	if !result.GetAccepted() {
		if result.GetFailure() != nil {
			return fmt.Errorf("command %s rejected (%s): %s", result.GetCommandId(), status, failureLabel(result.GetFailure()))
		}
		return fmt.Errorf("command %s rejected (%s)", result.GetCommandId(), status)
	}
	return nil
}

func deliveryStatus(result *agentdv1.CommandResult) string {
	return strings.TrimPrefix(result.GetDeliveryStatus().String(), "DELIVERY_STATUS_")
}

func writeHumanReceipt(out io.Writer, result *agentdv1.CommandResult, inputID string) error {
	if result == nil {
		return fmt.Errorf("daemon returned no command receipt")
	}
	line := fmt.Sprintf("accepted=%t", result.GetAccepted())
	if !result.GetAccepted() || result.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_UNSPECIFIED {
		line += " status=" + deliveryStatus(result)
	}
	line += " command_id=" + result.GetCommandId()
	if level := result.GetEffectiveReasoningEffort(); level != "" {
		line += " effective_reasoning_effort=" + textCell(level)
	}
	if inputID != "" {
		line += " input_id=" + inputID
	}
	if result.GetFailure() != nil {
		line += " " + failureLabel(result.GetFailure())
	}
	_, err := fmt.Fprintln(out, line)
	return err
}

func writeJSONReceipt(out io.Writer, result *agentdv1.CommandResult, inputID string) error {
	options := wireJSON
	options.EmitDefaultValues = true
	data, err := options.Marshal(result)
	if err != nil {
		return err
	}
	if inputID != "" {
		return json.NewEncoder(out).Encode(struct {
			InputID string          `json:"input_id"`
			Result  json.RawMessage `json:"result"`
		}{InputID: inputID, Result: data})
	}
	_, err = out.Write(append(data, '\n'))
	return err
}

func newEffortCmd(flags *globalFlags) *cobra.Command {
	return newControlCmd(flags, "effort <run-id> <level>", "Set and verify the reasoning effort of an idle session", 2, func(ctx context.Context, controls runControls, commandID string, args []string) (*agentdv1.CommandResult, error) {
		id, err := idOrNew(commandID)
		if err != nil {
			return nil, err
		}
		resp, err := controls.client.SetReasoningEffort(ctx, connect.NewRequest(&agentdv1.SetReasoningEffortRequest{RunId: controls.runID, CommandId: id, ReasoningEffort: args[1]}))
		if err != nil {
			return nil, fmt.Errorf("set reasoning effort: %w", err)
		}
		return resp.Msg.GetResult(), nil
	})
}
