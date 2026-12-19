package claude

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"agentd.dev/agentd/internal/inputqueue"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type input struct {
	id, content, snapshotText, commandID string
	sender                               *pb.ActorRef
	blocks                               []userContentBlock
	editable                             bool
}

type userContentBlock struct {
	Type   string       `json:"type"`
	Text   *string      `json:"text,omitempty"`
	Source *imageSource `json:"source,omitempty"`
}

type imageSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type,omitempty"`
	Data      string `json:"data,omitempty"`
	URL       string `json:"url,omitempty"`
}

func newInput(commandID, id string, sender *pb.ActorRef, content string, parts []*pb.InputPart) (input, error) {
	in := input{
		id: id, content: content, snapshotText: content, commandID: commandID,
		sender: proto.CloneOf(sender), editable: true,
	}
	if len(parts) == 0 {
		return in, nil
	}
	var summary []string
	if content != "" {
		in.blocks = append(in.blocks, userContentBlock{Type: "text", Text: &content})
		summary = append(summary, content)
	}
	for _, part := range parts {
		switch part.GetKind() {
		case "text":
			text := part.GetText()
			in.blocks = append(in.blocks, userContentBlock{Type: "text", Text: &text})
			summary = append(summary, text)
		case "image":
			source, err := newImageSource(part)
			if err != nil {
				return input{}, err
			}
			in.blocks = append(in.blocks, userContentBlock{Type: "image", Source: &source})
			summary = append(summary, strings.TrimSpace("[image] "+part.GetLabel()))
		case "file_ref":
			ref := fileReference(part)
			in.blocks = append(in.blocks, userContentBlock{Type: "text", Text: &ref})
			summary = append(summary, ref)
		default:
			return input{}, fmt.Errorf("unsupported Claude input part kind %q", part.GetKind())
		}
	}
	in.content = strings.Join(summary, "\n")
	in.snapshotText = inputqueue.SnapshotText(content, parts)
	in.editable = inputqueue.Editable(parts)
	// A lone text part can use the legacy string representation.
	if content == "" && len(parts) == 1 && parts[0].GetKind() == "text" {
		in.blocks = nil
	}
	return in, nil
}

func (in input) wireContent() any {
	if len(in.blocks) != 0 {
		return in.blocks
	}
	return in.content
}

func newImageSource(part *pb.InputPart) (imageSource, error) {
	if data := part.GetDataBase64(); data != "" {
		mimeType := part.GetMimeType()
		if mimeType == "" {
			mimeType = "image/png"
		}
		return imageSource{Type: "base64", MediaType: mimeType, Data: data}, nil
	}
	uri := part.GetUri()
	u, err := url.Parse(uri)
	if err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" {
		return imageSource{Type: "url", URL: uri}, nil
	}
	return imageSource{}, errors.New("Claude image input requires base64 data or an HTTP(S) URI")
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
