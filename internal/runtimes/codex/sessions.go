package codex

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.SessionLister = (*Driver)(nil)

type sessionView struct {
	cursorPrefix string
	managed      bool
	appServer    bool
}

var sessionViews = [...]sessionView{
	{},
	{cursorPrefix: "codex:list:app:", appServer: true},
	{cursorPrefix: "codex:list:managed:", managed: true},
	{cursorPrefix: "codex:list:managed-app:", managed: true, appServer: true},
}

func (d *Driver) ListSessions(ctx context.Context, workdir string, limit int, cursor string) ([]*agentdv1.RuntimeSessionInfo, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return nil, "", fmt.Errorf("find codex executable: %w", err)
	}
	localEnv, err := nativeHomeEnvironment()
	if err != nil {
		return nil, "", err
	}
	views := sessionViews[:2]
	if d.hasSeparateManagedHome(strings.TrimPrefix(localEnv[0], "CODEX_HOME=")) {
		views = sessionViews[:]
	}
	if limit <= 0 {
		limit = 50
	}
	start := 0
	for i, view := range sessionViews[1:] {
		if next, ok := strings.CutPrefix(cursor, view.cursorPrefix); ok {
			cursor, start = next, i+1
			break
		}
	}
	if start >= len(views) {
		return nil, "", fmt.Errorf("Codex session source for this cursor is unavailable")
	}

	// The default Codex list preserves CLI, VS Code and desktop history.
	// App-server threads are a disjoint view with their own upstream cursors.
	var items []*agentdv1.RuntimeSessionInfo
	for i := start; i < len(views); i++ {
		view := views[i]
		if len(items) == limit {
			return items, view.cursorPrefix, nil
		}
		env := localEnv
		if view.managed {
			env, err = sessionHomeEnvironment(d.sessionStoreDir)
			if err != nil {
				return nil, "", err
			}
		}
		page, next, err := d.listSessionPage(ctx, path, workdir, limit-len(items), cursor, env, view)
		if err != nil {
			return nil, "", err
		}
		items = append(items, page...)
		if next != "" {
			return items, view.cursorPrefix + next, nil
		}
		cursor = ""
	}
	return items, "", nil
}

func (d *Driver) hasSeparateManagedHome(native string) bool {
	if d.sessionStoreDir == "" {
		return false
	}
	managed, err := os.Stat(filepath.Join(d.sessionStoreDir, "codex"))
	if os.IsNotExist(err) {
		return false
	}
	user, userErr := os.Stat(native)
	return err != nil || userErr != nil || !os.SameFile(managed, user)
}

func (d *Driver) listSessionPage(ctx context.Context, path, workdir string, limit int, cursor string, env []string, view sessionView) ([]*agentdv1.RuntimeSessionInfo, string, error) {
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
	var sourceKinds []string
	if view.appServer {
		sourceKinds = []string{"appServer"}
	}
	err = s.call(ctx, "thread/list", struct {
		Limit          int      `json:"limit"`
		Cursor         string   `json:"cursor,omitempty"`
		Cwd            string   `json:"cwd,omitempty"`
		ModelProviders []string `json:"modelProviders"`
		SourceKinds    []string `json:"sourceKinds,omitempty"`
	}{limit, cursor, workdir, []string{}, sourceKinds}, &page)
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
		handle := thread.ID
		if view.managed {
			handle = managedHandlePrefix + handle
		}
		info := &agentdv1.RuntimeSessionInfo{
			RuntimeId: d.ID(), NativeSessionHandle: handle, Title: title, Workdir: thread.Cwd,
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
