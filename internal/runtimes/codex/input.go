package codex

import (
	"errors"
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/inputqueue"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type delivery struct {
	commandID, inputID, content, snapshotText string
	sender                                    *pb.ActorRef
	items                                     []turnInputItem
	editable                                  bool
}

type turnInputItem struct {
	Type string  `json:"type"`
	Text *string `json:"text,omitempty"`
	URL  string  `json:"url,omitempty"`
	Path string  `json:"path,omitempty"`
}

func newDelivery(commandID, inputID string, sender *pb.ActorRef, content string, parts []*pb.InputPart) (delivery, error) {
	in := delivery{commandID: commandID, inputID: inputID, content: content, sender: proto.CloneOf(sender)}
	if content != "" || len(parts) == 0 {
		in.items = append(in.items, turnInputItem{Type: "text", Text: &content})
	}
	var summary []string
	if content != "" {
		summary = append(summary, content)
	}
	for _, part := range parts {
		switch part.GetKind() {
		case "text":
			text := part.GetText()
			in.items = append(in.items, turnInputItem{Type: "text", Text: &text})
			summary = append(summary, text)
		case "image":
			item, err := imageItem(part)
			if err != nil {
				return in, err
			}
			in.items = append(in.items, item)
			summary = append(summary, strings.TrimSpace("[image] "+part.GetLabel()))
		case "file_ref":
			ref := fileReference(part)
			in.items = append(in.items, turnInputItem{Type: "text", Text: &ref})
			summary = append(summary, ref)
		default:
			return in, fmt.Errorf("unsupported codex input part kind %q", part.GetKind())
		}
	}
	in.content = strings.Join(summary, "\n")
	in.snapshotText = inputqueue.SnapshotText(content, parts)
	in.editable = inputqueue.Editable(parts)
	return in, nil
}

func imageItem(part *pb.InputPart) (turnInputItem, error) {
	if data := part.GetDataBase64(); data != "" {
		mimeType := part.GetMimeType()
		if mimeType == "" {
			mimeType = "image/png"
		}
		return turnInputItem{Type: "image", URL: "data:" + mimeType + ";base64," + data}, nil
	}
	if uri := part.GetUri(); uri != "" {
		return turnInputItem{Type: "image", URL: uri}, nil
	}
	if path := part.GetPath(); path != "" {
		return turnInputItem{Type: "localImage", Path: path}, nil
	}
	return turnInputItem{}, errors.New("codex image input requires base64 data, a URI, or a local path")
}

func fileReference(part *pb.InputPart) string {
	path := part.GetPath()
	if path == "" {
		path = part.GetUri()
	}
	start, end := part.GetStartLine(), part.GetEndLine()
	switch {
	case start > 0 && end > 0:
		path += fmt.Sprintf(" (lines %d-%d)", start, end)
	case start > 0:
		path += fmt.Sprintf(" (line %d)", start)
	case end > 0:
		path += fmt.Sprintf(" (through line %d)", end)
	}
	return strings.TrimSpace("[file_ref] " + strings.TrimSpace(path+" "+part.GetLabel()))
}
