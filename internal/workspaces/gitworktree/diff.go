package gitworktree

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var _ spi.WorkspaceDiffer = (*Provider)(nil)

func indexTree(ctx context.Context, dir, staging string, populate func([]string) error) (string, error) {
	temp, err := os.MkdirTemp(staging, "agentd-index-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(temp)
	env := []string{"GIT_INDEX_FILE=" + filepath.Join(temp, "index")}
	if err := populate(env); err != nil {
		return "", err
	}
	var out bytes.Buffer
	err = executeGit(ctx, dir, env, nil, &out, "write-tree")
	return strings.TrimSpace(out.String()), err
}

func snapshotWorktree(ctx context.Context, dir, head, staging string) (string, error) {
	top, err := revParse(ctx, dir, "--show-toplevel")
	if err != nil {
		return "", err
	}
	return indexTree(ctx, top, staging, func(env []string) error {
		if err := executeGit(ctx, top, env, nil, nil, "read-tree", head); err != nil {
			return err
		}
		return executeGit(ctx, top, env, nil, nil, "add", "-A", "--", ".")
	})
}

func (p *Provider) Diff(ctx context.Context, workdir string, includePatch bool, maxPatchBytes int) (*agentdv1.GetRunDiffResponse, error) {
	summary, err := p.Inspect(ctx, workdir)
	if err != nil {
		return nil, err
	}
	dirty, err := gitOutput(ctx, workdir, "status", "--porcelain", "--untracked-files=normal")
	if err != nil {
		return nil, err
	}
	staging, err := p.stagingDir()
	if err != nil {
		return nil, err
	}
	tree, err := snapshotWorktree(ctx, workdir, summary.HeadSha, staging)
	if err != nil {
		return nil, err
	}
	base := summary.BaseSha
	status, err := gitOutput(ctx, workdir, "diff", "--no-renames", "--name-status", "-z", base, tree, "--")
	if err != nil {
		return nil, err
	}
	stats, err := gitOutput(ctx, workdir, "diff", "--no-renames", "--numstat", "-z", base, tree, "--")
	if err != nil {
		return nil, err
	}
	response := &agentdv1.GetRunDiffResponse{WorkspaceDriver: p.Name(), ShadowGit: summary.ShadowGit,
		BaseSha: base, HeadSha: summary.HeadSha, Branch: summary.CheckoutBranch, Dirty: len(dirty) != 0}
	byPath := make(map[string]*agentdv1.ChangedFile)
	fields := nulFields(status)
	for i := 0; i+1 < len(fields); i += 2 {
		file := &agentdv1.ChangedFile{Status: fields[i], Path: strings.ToValidUTF8(fields[i+1], "�")}
		response.Files = append(response.Files, file)
		byPath[fields[i+1]] = file
	}
	for _, record := range nulFields(stats) {
		fields := strings.SplitN(record, "\t", 3)
		if len(fields) != 3 {
			continue
		}
		if file := byPath[fields[2]]; file != nil {
			added, _ := strconv.ParseInt(fields[0], 10, 32)
			deleted, _ := strconv.ParseInt(fields[1], 10, 32)
			file.Additions, file.Deletions = int32(added), int32(deleted)
		}
	}
	if includePatch {
		if maxPatchBytes <= 0 {
			maxPatchBytes = 64 << 10
		}
		patch := limitedPatch{limit: maxPatchBytes}
		if err := executeGit(ctx, workdir, nil, nil, &patch, "diff", "--no-color", "--no-ext-diff", "--no-textconv", base, tree, "--"); err != nil {
			return nil, err
		}
		data := patch.buffer.Bytes()
		for patch.truncated && len(data) > 0 {
			last, size := utf8.DecodeLastRune(data)
			if last != utf8.RuneError || size > 1 {
				break
			}
			data = data[:len(data)-1]
		}
		response.Patch = strings.ToValidUTF8(string(data), "?")
		response.PatchTruncated = patch.truncated
	}
	return response, nil
}

type limitedPatch struct {
	buffer    bytes.Buffer
	limit     int
	truncated bool
}

func (p *limitedPatch) Write(data []byte) (int, error) {
	count := min(len(data), p.limit-p.buffer.Len())
	if count < len(data) {
		p.truncated = true
	}
	p.buffer.Write(data[:count])
	return len(data), nil
}
