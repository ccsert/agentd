package pi

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.SessionLister = (*Driver)(nil)

type sessionEntry struct {
	Type          string `json:"type"`
	ID            string `json:"id"`
	Cwd           string `json:"cwd"`
	Name          string `json:"name"`
	Timestamp     string `json:"timestamp"`
	ParentSession string `json:"parentSession"`
}

func profileSessionDir(root string) (string, error) {
	if root == "" {
		return "", nil
	}
	dir, err := filepath.Abs(filepath.Join(root, "pi"))
	if err != nil {
		return "", err
	}
	if info, err := os.Lstat(dir); err == nil && !info.IsDir() {
		return "", errors.New("Pi session store must be a regular directory")
	} else if err != nil && !os.IsNotExist(err) {
		return "", err
	}
	return dir, nil
}

func canonicalPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if os.IsNotExist(err) {
		return abs, nil
	}
	return resolved, err
}

func samePath(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func piAgentDir() (string, error) {
	if dir := os.Getenv("PI_CODING_AGENT_DIR"); dir != "" {
		return filepath.Abs(dir)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".pi", "agent"), nil
}

func sourceSession(dir, workdir, handle string) (string, error) {
	cwd, err := canonicalPath(workdir)
	if err != nil {
		return "", err
	}
	if dir == "" {
		agentDir, err := piAgentDir()
		if err != nil {
			return "", err
		}
		safeCwd := strings.NewReplacer("/", "-", "\\", "-", ":", "-").Replace(strings.TrimLeft(cwd, "/\\"))
		dir = filepath.Join(agentDir, "sessions", "--"+safeCwd+"--")
	}
	realDir, err := canonicalPath(dir)
	if err != nil {
		return "", err
	}
	path := handle
	if !filepath.IsAbs(path) {
		if filepath.Base(path) != path {
			return "", errors.New("invalid Pi session handle")
		}
		if filepath.Ext(path) != ".jsonl" {
			return sessionPathByID(dir, cwd, path)
		}
		path = filepath.Join(dir, path)
	} else {
		parent, err := canonicalPath(filepath.Dir(path))
		if err != nil || !samePath(parent, realDir) {
			return "", errors.New("Pi session handle is outside the configured session directory")
		}
		path = filepath.Join(dir, filepath.Base(path))
	}
	if _, err := sessionFileHeader(path, cwd); err != nil {
		return "", err
	}
	return path, nil
}

func sessionPathByID(dir, cwd, id string) (string, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	var match string
	for _, entry := range files {
		if !entry.Type().IsRegular() || filepath.Ext(entry.Name()) != ".jsonl" {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		header, err := sessionFileHeader(path, cwd)
		if err != nil || header.ID != id {
			continue
		}
		if match != "" {
			return "", errors.New("Pi session ID is ambiguous in the configured session directory")
		}
		match = path
	}
	if match == "" {
		return "", errors.New("Pi session ID was not found in the configured session directory")
	}
	return match, nil
}

func sessionFileHeader(path, cwd string) (sessionEntry, error) {
	file, err := openSessionFile(path)
	if err != nil {
		return sessionEntry{}, fmt.Errorf("open Pi session file: %w", err)
	}
	defer file.Close()
	head, err := readSessionHeader(bufio.NewReaderSize(file, 64*1024))
	if err != nil {
		return sessionEntry{}, err
	}
	sourceCwd, err := canonicalPath(head.Cwd)
	if err != nil || !samePath(sourceCwd, cwd) {
		return sessionEntry{}, errors.New("Pi session working directory does not match the requested workspace")
	}
	return head, nil
}

func verifyFork(state sessionInfo, source, workdir string, sb spi.SandboxExecutor) error {
	cwd, err := canonicalPath(workdir)
	if err != nil {
		return err
	}
	stateFile := state.File
	if sb != nil && strings.HasPrefix(stateFile, "/") {
		mapped, err := runtimes.ResolveSandboxPathToHost(sb, spi.SandboxStagingSession, stateFile)
		if err != nil {
			return unsupported("Pi --fork did not return a session file inside the profile session directory")
		}
		stateFile = mapped
	}
	if !filepath.IsAbs(stateFile) || samePath(filepath.Base(stateFile), filepath.Base(source)) {
		return unsupported("Pi --fork did not return an independent session file")
	}
	dir, dirErr := canonicalPath(filepath.Dir(stateFile))
	sourceDir, sourceErr := canonicalPath(filepath.Dir(source))
	if dirErr != nil || sourceErr != nil || !samePath(dir, sourceDir) {
		return unsupported("Pi --fork did not return a session file inside the profile session directory")
	}
	head, err := sessionFileHeader(stateFile, cwd)
	if err != nil {
		return fmt.Errorf("validate Pi fork session: %w", err)
	}
	parentPath := head.ParentSession
	if sb != nil && strings.HasPrefix(parentPath, "/") {
		mapped, err := runtimes.ResolveSandboxPathToHost(sb, spi.SandboxStagingSession, parentPath)
		if err != nil {
			return unsupported("Pi --fork returned a session with a different source")
		}
		parentPath = mapped
	}
	if head.ID != state.ID || !filepath.IsAbs(parentPath) {
		return unsupported("Pi --fork did not identify the new session and its source")
	}
	parent, parentErr := canonicalPath(parentPath)
	original, originalErr := canonicalPath(source)
	if parentErr != nil || originalErr != nil || !samePath(parent, original) {
		return unsupported("Pi --fork returned a session with a different source")
	}
	return nil
}

func openSessionFile(path string) (*os.File, error) {
	if filepath.Ext(path) != ".jsonl" {
		return nil, errors.New("Pi session handle must identify a JSONL file")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("Pi session handle must identify a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	if opened, err := file.Stat(); err != nil || !os.SameFile(info, opened) {
		_ = file.Close()
		return nil, errors.New("Pi session file changed while opening")
	}
	return file, nil
}

func readSessionHeader(reader *bufio.Reader) (sessionEntry, error) {
	var entry sessionEntry
	line, err := reader.ReadSlice('\n')
	if (err != nil && err != io.EOF) || json.Unmarshal(line, &entry) != nil ||
		entry.Type != "session" || entry.ID == "" || !filepath.IsAbs(entry.Cwd) {
		return entry, errors.New("invalid Pi JSONL session header")
	}
	return entry, nil
}

type sessionCursor struct {
	At   time.Time `json:"at"`
	File string    `json:"file"`
}

type listedSession struct {
	key  sessionCursor
	info *pb.RuntimeSessionInfo
}

func (d *Driver) ListSessions(ctx context.Context, workdir string, limit int, cursor string) ([]*pb.RuntimeSessionInfo, string, error) {
	var after sessionCursor
	if cursor != "" {
		if len(cursor) > 2048 {
			return nil, "", errors.New("invalid Pi session cursor")
		}
		data, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil || json.Unmarshal(data, &after) != nil || after.File == "" {
			return nil, "", errors.New("invalid Pi session cursor")
		}
	}
	dir, err := profileSessionDir(d.sessionStoreDir)
	if err != nil || dir == "" {
		return nil, "", err
	}
	if workdir != "" {
		workdir, err = canonicalPath(workdir)
		if err != nil {
			return nil, "", err
		}
	}
	files, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	if limit <= 0 {
		limit = 20
	}
	var matches []listedSession
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		if !file.Type().IsRegular() || filepath.Ext(file.Name()) != ".jsonl" {
			continue
		}
		item, ok := readSession(ctx, filepath.Join(dir, file.Name()), workdir)
		if ok && (cursor == "" || compareSession(item.key, after) > 0) {
			matches = append(matches, item)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	slices.SortFunc(matches, func(a, b listedSession) int { return compareSession(a.key, b.key) })
	var next string
	if len(matches) > limit {
		matches = matches[:limit]
		data, err := json.Marshal(matches[limit-1].key)
		if err != nil {
			return nil, "", err
		}
		next = base64.RawURLEncoding.EncodeToString(data)
	}
	page := make([]*pb.RuntimeSessionInfo, 0, len(matches))
	for _, item := range matches {
		item.info.RuntimeId = d.ID()
		page = append(page, item.info)
	}
	return page, next, nil
}

func compareSession(a, b sessionCursor) int {
	if cmp := b.At.Compare(a.At); cmp != 0 {
		return cmp
	}
	return strings.Compare(a.File, b.File)
}

func readSession(ctx context.Context, path, workdir string) (listedSession, bool) {
	file, err := openSessionFile(path)
	if err != nil {
		return listedSession{}, false
	}
	defer file.Close()
	reader := bufio.NewReaderSize(file, 64*1024)
	head, err := readSessionHeader(reader)
	if err != nil {
		return listedSession{}, false
	}
	cwd, err := canonicalPath(head.Cwd)
	if err != nil || (workdir != "" && !samePath(workdir, cwd)) {
		return listedSession{}, false
	}
	updated, _ := time.Parse(time.RFC3339Nano, head.Timestamp)
	var title string
	for ctx.Err() == nil {
		var entry sessionEntry
		line, err := reader.ReadSlice('\n')
		if err == bufio.ErrBufferFull {
			// Ignore an oversized entry and resume at the next JSONL boundary.
			for err == bufio.ErrBufferFull && ctx.Err() == nil {
				_, err = reader.ReadSlice('\n')
			}
		} else if json.Unmarshal(line, &entry) == nil && entry.Type != "" {
			if t, err := time.Parse(time.RFC3339Nano, entry.Timestamp); err == nil && t.After(updated) {
				updated = t
			}
			if entry.Type == "session_info" {
				title = entry.Name
			}
		}
		if err != nil {
			break
		}
	}
	if updated.IsZero() {
		if info, err := file.Stat(); err == nil {
			updated = info.ModTime()
		}
	}
	item := listedSession{key: sessionCursor{At: updated, File: filepath.Base(path)},
		info: &pb.RuntimeSessionInfo{NativeSessionHandle: path, Workdir: cwd, Title: title}}
	if stamp := timestamppb.New(updated); !updated.IsZero() && stamp.IsValid() {
		item.info.UpdatedAt = stamp
	}
	return item, true
}
