package codex

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.SessionLister = (*Driver)(nil)

func (d *Driver) ListSessions(ctx context.Context, workdir string, limit int, cursor string) ([]*agentdv1.RuntimeSessionInfo, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return nil, "", fmt.Errorf("find codex executable: %w", err)
	}
	env, err := sessionHomeEnvironment(d.sessionStoreDir)
	if err != nil {
		return nil, "", err
	}
	s, err := d.spawn(ctx, path, spi.OpenRequest{}, env, "")
	if err != nil {
		return nil, "", err
	}
	defer s.Close(context.Background(), true)
	if err := s.initialize(ctx); err != nil {
		return nil, "", err
	}
	var page struct {
		Data []struct {
			ID        string `json:"id"`
			Title     string `json:"title"`
			Name      string `json:"name"`
			Preview   string `json:"preview"`
			Cwd       string `json:"cwd"`
			UpdatedAt *int64 `json:"updatedAt"`
		} `json:"data"`
		NextCursor string `json:"nextCursor"`
	}
	err = s.call(ctx, "thread/list", struct {
		Limit          int      `json:"limit"`
		Cursor         string   `json:"cursor,omitempty"`
		Cwd            string   `json:"cwd,omitempty"`
		ModelProviders []string `json:"modelProviders"`
	}{limit, cursor, workdir, []string{}}, &page)
	if err != nil {
		var rejected *rpcError
		if errors.As(err, &rejected) && rejected.Code == -32601 {
			return nil, "", fmt.Errorf("%s: Codex server does not support thread/list", agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION)
		}
		return nil, "", err
	}
	sessions := make([]*agentdv1.RuntimeSessionInfo, 0, len(page.Data))
	for _, thread := range page.Data {
		title := thread.Title
		if title == "" {
			title = thread.Name
		}
		if title == "" {
			title = thread.Preview
		}
		info := &agentdv1.RuntimeSessionInfo{
			RuntimeId: d.ID(), NativeSessionHandle: thread.ID, Title: title, Workdir: thread.Cwd,
		}
		if thread.UpdatedAt != nil {
			stamp := timestamppb.New(time.Unix(*thread.UpdatedAt, 0))
			if stamp.IsValid() {
				info.UpdatedAt = stamp
			}
		}
		sessions = append(sessions, info)
	}
	return sessions, page.NextCursor, nil
}
