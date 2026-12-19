package acp

import (
	"errors"
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/inputqueue"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/proto"
)

type promptInput struct {
	id           string
	sender       *pb.ActorRef
	text         string
	snapshotText string
	parts        []*pb.InputPart
	blocks       []acpsdk.ContentBlock
	editable     bool
}

func newPromptInput(id string, sender *pb.ActorRef, content string, parts []*pb.InputPart, imageSupported bool) (promptInput, error) {
	input := promptInput{id: id, sender: proto.CloneOf(sender), text: content, parts: parts}
	if content != "" || len(parts) == 0 {
		input.blocks = append(input.blocks, acpsdk.TextBlock(content))
	}
	summary := []string{}
	if content != "" {
		summary = append(summary, content)
	}
	for _, part := range input.parts {
		switch part.GetKind() {
		case "text":
			input.blocks = append(input.blocks, acpsdk.TextBlock(part.GetText()))
			summary = append(summary, part.GetText())
		case "image":
			if !imageSupported {
				return promptInput{}, errors.New("The ACP handshake did not advertise image input")
			}
			block, err := imageBlock(part)
			if err != nil {
				return promptInput{}, err
			}
			input.blocks = append(input.blocks, block)
			summary = append(summary, strings.TrimSpace("[image] "+part.GetLabel()))
		case "file_ref":
			ref := fileReference(part)
			input.blocks = append(input.blocks, acpsdk.TextBlock(ref))
			summary = append(summary, ref)
		default:
			return promptInput{}, fmt.Errorf("unsupported ACP input part kind %q", part.GetKind())
		}
	}
	input.text = strings.Join(summary, "\n")
	input.snapshotText = inputqueue.SnapshotText(content, parts)
	input.editable = inputqueue.Editable(parts)
	return input, nil
}

func imageBlock(part *pb.InputPart) (acpsdk.ContentBlock, error) {
	uri, mimeType := part.GetUri(), part.GetMimeType()
	if data := part.GetDataBase64(); data != "" {
		if mimeType == "" {
			mimeType = "image/png"
		}
		block := acpsdk.ImageBlock(data, mimeType)
		if uri != "" {
			block.Image.Uri = &uri
		}
		return block, nil
	}
	if uri == "" {
		return acpsdk.ContentBlock{}, errors.New("ACP image input requires base64 data or a URI")
	}
	name := part.GetLabel()
	if name == "" {
		name = uri
	}
	block := acpsdk.ResourceLinkBlock(name, uri)
	if mimeType != "" {
		block.ResourceLink.MimeType = &mimeType
	}
	return block, nil
}

func fileReference(part *pb.InputPart) string {
	path := part.GetPath()
	if path == "" {
		path = part.GetUri()
	}
	start, end := part.GetStartLine(), part.GetEndLine()
	switch {
	case start > 0 && end > 0:
		path += fmt.Sprintf(":%d-%d", start, end)
	case start > 0:
		path += fmt.Sprintf(":%d", start)
	case end > 0:
		path += fmt.Sprintf(":-%d", end)
	}
	return strings.TrimSpace("[file: " + path + "] " + part.GetLabel())
}
