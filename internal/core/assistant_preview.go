package core

import (
	"context"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Only the authenticated local operator may opt into previews. The runtime's
// snapshot is never stored, broadcast to other subscribers or sent to hooks.
func (k *Kernel) previewSource(runID, streamID string) (*activeRun, spi.AssistantPreviewSource) {
	ar := k.activeRun(runID)
	if ar == nil || ar.streamID != streamID || ar.origin != originLocal || ar.redactor == nil || ar.outputSchema != nil {
		return nil, nil
	}
	src, _ := ar.session.(spi.AssistantPreviewSource)
	return ar, src
}

func (k *Kernel) AttachAssistantPreview(run *pb.GetRunResponse) {
	if run.GetCollaborationMode() != localOnly || !run.GetActivity().GetIsGenerating() {
		return
	}
	ar, src := k.previewSource(run.RunId, run.StreamId)
	if src == nil {
		return
	}
	text, revision, _ := src.AssistantPreview()
	run.AssistantPreviewRevision = revision
	if text != "" {
		run.AssistantPreview, _ = ar.redactor.Scrub(text)
	}
}

// SubscribeUntilPreview follows the same WAL subscription as Subscribe.
// No artificial records or additional cursor positions are introduced.
func (k *Kernel) SubscribeUntilPreview(ctx context.Context, runID, streamID string, afterSeq, revision uint64, emit func(*pb.RecordEnvelope) error) error {
	var wake <-chan struct{}
	if _, src := k.previewSource(runID, streamID); src != nil {
		_, current, changed := src.AssistantPreview()
		if changed != nil {
			meta, found, err := k.store.GetRunHybridMeta(ctx, runID)
			if err == nil && found && meta.CollaborationMode == localOnly {
				if current != revision {
					// Replay still takes precedence if a real record raced the snapshot.
					ready := make(chan struct{})
					close(ready)
					wake = ready
				} else {
					wake = changed
				}
			}
		}
	}
	return k.subscribe(ctx, streamID, afterSeq, true, nil, wake, emit)
}
