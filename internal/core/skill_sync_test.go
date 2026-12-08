package core_test

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type skillArchiveEntry struct {
	name, data string
	mode       os.FileMode
}

func testSkillArchive(t *testing.T, format string, entries ...skillArchiveEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	switch format {
	case "tar":
		gz := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gz)
		for _, entry := range entries {
			header := &tar.Header{Name: entry.name, Typeflag: tar.TypeReg, Mode: int64(entry.mode.Perm()), Size: int64(len(entry.data))}
			if entry.mode&os.ModeSymlink != 0 {
				header.Typeflag, header.Linkname, header.Size = tar.TypeSymlink, entry.data, 0
			}
			if err := tw.WriteHeader(header); err != nil {
				t.Fatal(err)
			}
			if header.Typeflag == tar.TypeReg {
				if _, err := tw.Write([]byte(entry.data)); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
	case "zip":
		zw := zip.NewWriter(&buf)
		for _, entry := range entries {
			header := &zip.FileHeader{Name: entry.name, Method: zip.Deflate}
			header.SetMode(entry.mode)
			file, err := zw.CreateHeader(header)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.Write([]byte(entry.data)); err != nil {
				t.Fatal(err)
			}
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown archive format %q", format)
	}
	return buf.Bytes()
}

func testSkillDigest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func testSuccessRecord() *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
	}}}
}

func TestRemoteSkillBundlesAndReceipts(t *testing.T) {
	for _, format := range []string{"tar", "zip"} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			const secretHeader = "private-skill-header-value"
			const signature = "private-skill-url-signature"
			archive := testSkillArchive(t, format, skillArchiveEntry{"SKILL.md", "# Test skill", 0o600}, skillArchiveEntry{"bin/helper", "example", 0o700})
			digest := testSkillDigest(archive)
			var downloads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				downloads.Add(1)
				if r.Method != http.MethodGet || r.Header.Get("X-Skill-Key") != secretHeader || r.URL.Query().Get("sig") != signature {
					t.Errorf("unexpected transfer request")
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				_, _ = w.Write(archive)
			}))
			defer server.Close()
			rawURL := server.URL + "/skill?sig=" + signature
			conf := core.StorageConfig{ArtifactsDir: t.TempDir(), ScratchDir: t.TempDir(), AllowedArtifactHosts: []string{"127.0.0.1"}}
			var opens atomic.Int32
			driver := &hybridDriver{open: func(req spi.OpenRequest, s *hybridSession) {
				if req.Spec.GetSkills()[0].GetBundleTransfer() != nil {
					t.Error("driver received transfer credentials")
				}
				for _, skill := range req.Skills.Skills {
					content, err := os.ReadFile(skill.SkillFile)
					if err != nil || len(content) == 0 {
						t.Errorf("projection missing SKILL.md: %v", err)
					}
					if skill.Name == "packed" {
						info, err := os.Stat(filepath.Join(skill.Dir, "bin", "helper"))
						if err != nil || runtime.GOOS != "windows" && info.Mode().Perm()&0o100 == 0 {
							t.Errorf("executable owner bit missing: %v", err)
						}
					}
				}
				if opens.Add(1) <= 2 {
					s.events <- semantic(text, rawURL+" "+signature+" "+secretHeader)
				} else {
					s.events <- semantic(text, req.Spec.GetSkills()[0].GetDescription())
				}
				s.events <- testSuccessRecord()
			}}
			k, st := hybridFixture(t, driver, nil)
			k.WithStorage(conf)
			k.SetHybridPolicy(core.HybridPolicy{Profile: "remote-skills"})
			k.WithLifecycleHooks(providerStartHook("observe-safe-skill", 1, func(req *pb.BeforeStartRunRequest) *pb.RunSpecPatch {
				skill := req.GetSpec().GetSkills()[0]
				if skill.GetBundleTransfer() != nil || strings.Contains(skill.GetDescription(), secretHeader) {
					t.Error("before-start hook received transfer credentials")
				}
				return nil
			}))
			bundle := &pb.CapabilityBundle{Skills: []*pb.SkillSpec{{
				Name: "packed", Version: "1.0", Locked: true, Description: secretHeader,
				BundleTransfer: &pb.ArtifactTransferTarget{
					DownloadUrl: rawURL, ExpectedSha256: strings.ToUpper(digest), Headers: map[string]string{"X-Skill-Key": secretHeader},
				},
			}}}
			if err := k.ApplyCapabilityBundle(t.Context(), bundle); err != nil {
				t.Fatal(err)
			}
			if view := k.ActiveCapabilityBundle().GetSkills()[0]; view.GetBundleTransfer() != nil || strings.Contains(view.GetDescription(), secretHeader) {
				t.Fatalf("effective capability view leaked transfer credentials: %v", view)
			}
			spec := &pb.RunSpec{RuntimeId: "fake", Skills: []*pb.SkillSpec{{
				Name: "inline", Files: []*pb.SkillFile{{Path: "SKILL.md", Content: []byte("# Inline")}},
			}}}
			start := func(kernel *core.Kernel, want string) []*pb.SkillReceipt {
				t.Helper()
				run, err := kernel.StartRun(t.Context(), spec, 1)
				if err != nil {
					t.Fatal(err)
				}
				got := waitWaveTerminal(t, kernel, run)
				receipts := got.GetAppliedSkills()
				if len(receipts) != 2 || receipts[0].GetName() != "packed" || receipts[0].GetVersion() != "1.0" ||
					receipts[0].GetSourceKind() != want || receipts[0].GetFileCount() != 2 || receipts[0].GetSha256() == "" ||
					receipts[0].GetTotalBytes() != 19 || receipts[1].GetSourceKind() != "inline_files" {
					t.Fatalf("skill receipts: %v", receipts)
				}
				summary, err := kernel.GetRunSummary(t.Context(), run.GetRunId())
				if err != nil || len(summary.GetAppliedSkills()) != 2 || !proto.Equal(summary.GetAppliedSkills()[0], receipts[0]) {
					t.Fatalf("run summary receipts: %v, %v", summary, err)
				}
				reports, err := st.ListPendingTerminals(t.Context(), 10)
				if err != nil {
					t.Fatal(err)
				}
				index := slices.IndexFunc(reports, func(r *pb.CompleteRunRequest) bool { return r.GetRunId() == run.GetRunId() })
				if index < 0 {
					t.Fatalf("terminal outbox missing run %q", run.GetRunId())
				}
				report := reports[index]
				if len(report.GetAppliedSkills()) != len(receipts) || !proto.Equal(report.GetAppliedSkills()[0], receipts[0]) ||
					strings.Contains(report.GetFinalSummary(), signature) || strings.Contains(report.GetFinalSummary(), secretHeader) {
					t.Fatalf("unsafe or incomplete terminal report: %v", report)
				}
				return receipts
			}
			first := start(k, "remote_bundle")
			cache := filepath.Join(conf.ArtifactsDir, "skill-cache", digest)
			old := time.Now().Add(-time.Hour)
			if err := os.Chtimes(cache, old, old); err != nil {
				t.Fatal(err)
			}
			second := start(k, "remote_bundle_cached")
			if info, err := os.Stat(cache); err != nil || !info.ModTime().After(old) ||
				first[0].GetSha256() != second[0].GetSha256() || downloads.Load() != 1 {
				t.Fatalf("cache hit did not reuse the verified bundle: %v, downloads %d", err, downloads.Load())
			}
			cachedBundle, found, err := st.GetCapabilityBundle(t.Context(), "remote-skills")
			cachedTransfer := cachedBundle.GetSkills()[0].GetBundleTransfer()
			if err != nil || !found || !strings.EqualFold(cachedTransfer.GetExpectedSha256(), digest) ||
				cachedTransfer.GetDownloadUrl() != "" || len(cachedTransfer.GetHeaders()) != 0 {
				t.Fatalf("unsafe or unusable persisted capability bundle: %v, %v", cachedBundle, err)
			}
			reloaded := newHybridKernel(t, st, nil, driver).WithStorage(conf)
			reloaded.SetHybridPolicy(core.HybridPolicy{Profile: "remote-skills"})
			if err := reloaded.LoadCachedCapabilityBundle(t.Context()); err != nil {
				t.Fatal(err)
			}
			start(reloaded, "remote_bundle_cached")
			if downloads.Load() != 1 {
				t.Fatalf("offline cached run made a transfer: %d", downloads.Load())
			}
		})
	}
}

func TestRemoteSkillBundleRejectsUnsafeInput(t *testing.T) {
	const unauthorizedHost = "localhost"
	for _, test := range []struct {
		name, format string
		extra        *skillArchiveEntry
		mutate       func(*pb.ArtifactTransferTarget)
		wantPolicy   bool
		wantCalls    int32
	}{
		{name: "disallowed host", format: "zip", mutate: func(t *pb.ArtifactTransferTarget) {
			t.DownloadUrl = strings.Replace(t.GetDownloadUrl(), "127.0.0.1", unauthorizedHost, 1)
		}, wantPolicy: true},
		{name: "missing digest", format: "zip", mutate: func(t *pb.ArtifactTransferTarget) { t.ExpectedSha256 = "" }, wantPolicy: true},
		{name: "invalid digest", format: "zip", mutate: func(t *pb.ArtifactTransferTarget) { t.ExpectedSha256 = strings.Repeat("z", 64) }, wantPolicy: true},
		{name: "digest mismatch", format: "zip", mutate: func(t *pb.ArtifactTransferTarget) { t.ExpectedSha256 = strings.Repeat("a", 64) }, wantPolicy: true, wantCalls: 1},
		{name: "zip relative path escape", format: "zip", extra: &skillArchiveEntry{"../outside", "denied", 0o600}, wantPolicy: true, wantCalls: 1},
		{name: "tar relative path escape", format: "tar", extra: &skillArchiveEntry{"nested/../outside", "denied", 0o600}, wantPolicy: true, wantCalls: 1},
		{name: "zip symbolic link", format: "zip", extra: &skillArchiveEntry{"link", "SKILL.md", os.ModeSymlink | 0o700}, wantCalls: 1},
		{name: "tar symbolic link", format: "tar", extra: &skillArchiveEntry{"link", "SKILL.md", os.ModeSymlink | 0o700}, wantCalls: 1},
		{name: "oversized uncompressed zip", format: "zip", extra: &skillArchiveEntry{"large", strings.Repeat("x", spi.MaxSkillBytes), 0o600}, wantCalls: 1},
		{name: "download byte cap", format: "tar", mutate: func(t *pb.ArtifactTransferTarget) { t.MaxBytes = 16 }, wantCalls: 1},
		{name: "redirect", format: "zip", mutate: func(t *pb.ArtifactTransferTarget) { t.DownloadUrl += "/redirect" }, wantPolicy: true, wantCalls: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			entries := []skillArchiveEntry{{"SKILL.md", "# Test", 0o600}}
			if test.extra != nil {
				entries = append(entries, *test.extra)
			}
			data := testSkillArchive(t, test.format, entries...)
			var downloaded atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				downloaded.Add(1)
				if r.URL.Path == "/redirect" {
					http.Redirect(w, r, "/bundle", http.StatusFound)
					return
				}
				_, _ = w.Write(data)
			}))
			defer server.Close()
			target := &pb.ArtifactTransferTarget{DownloadUrl: server.URL, ExpectedSha256: testSkillDigest(data)}
			if test.mutate != nil {
				test.mutate(target)
			}
			scratch := t.TempDir()
			k, _ := hybridFixture(t, &hybridDriver{open: func(spi.OpenRequest, *hybridSession) { t.Error("unsafe skill reached runtime") }}, nil)
			k.WithStorage(core.StorageConfig{ScratchDir: scratch, AllowedArtifactHosts: []string{"127.0.0.1"}})
			_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", Skills: []*pb.SkillSpec{{Name: "invalid", BundleTransfer: target}}}, 0)
			if err == nil || downloaded.Load() != test.wantCalls {
				t.Fatalf("unexpected transfer or acceptance: %v, count %d", err, downloaded.Load())
			}
			if test.wantPolicy {
				requirePolicyRejected(t, err)
			}
			list, _ := os.ReadDir(filepath.Join(scratch, "skill-cache"))
			if len(list) != 0 {
				t.Fatalf("rejected bundle left cache entries: %v", list)
			}
		})
	}
}

type cacheWorkspace struct {
	hybridWorkspace
	repoPath string
	dry      []bool
}

func (w *cacheWorkspace) ListRepoCaches(context.Context) ([]spi.ManagedArtifactRecord, error) {
	return []spi.ManagedArtifactRecord{{Path: w.repoPath, Managed: true, SizeBytes: 17, ExistsOnDisk: true}}, nil
}

func (w *cacheWorkspace) PruneRepoCaches(_ context.Context, _ time.Duration, dry bool) (int64, int64, []string, error) {
	w.dry = append(w.dry, dry)
	return 1, 17, []string{"repository cache test warning"}, nil
}

func TestRemoteSkillCacheConcurrencyInventoryAndGC(t *testing.T) {
	data := testSkillArchive(t, "zip", skillArchiveEntry{"SKILL.md", "# Test", 0o600})
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = w.Write(data)
	}))
	defer srv.Close()
	k, _ := hybridFixture(t, &hybridDriver{}, nil)
	conf := core.StorageConfig{ScratchDir: t.TempDir(), AllowedArtifactHosts: []string{"127.0.0.1"}}
	k.WithStorage(conf)
	provider := &cacheWorkspace{hybridWorkspace: hybridWorkspace{mode: pb.WorkspaceMode_WORKSPACE_MODE_PLUGIN}, repoPath: filepath.Join(t.TempDir(), "repository")}
	k.Workspaces().MustRegister(provider)
	digest := testSkillDigest(data)
	spec := &pb.RunSpec{RuntimeId: "fake", Skills: []*pb.SkillSpec{{Name: "same", BundleTransfer: &pb.ArtifactTransferTarget{DownloadUrl: srv.URL, ExpectedSha256: digest}}}}
	type openResult struct {
		run *pb.StartRunResponse
		err error
	}
	results := make(chan openResult, 4)
	var open sync.WaitGroup
	for range cap(results) {
		open.Go(func() {
			run, err := k.StartRun(t.Context(), spec, 0)
			results <- openResult{run, err}
		})
	}
	open.Wait()
	close(results)
	var runs []*pb.StartRunResponse
	kinds := make(map[string]int)
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		runs = append(runs, result.run)
		run, err := k.GetRun(t.Context(), result.run.GetRunId())
		if err != nil || len(run.GetAppliedSkills()) != 1 {
			t.Fatalf("missing active-run receipt: %v, %v", run, err)
		}
		kinds[run.GetAppliedSkills()[0].GetSourceKind()]++
	}
	if calls.Load() != 1 || kinds["remote_bundle"] != 1 || kinds["remote_bundle_cached"] != len(runs)-1 {
		t.Fatalf("concurrent cache result: calls %d, kinds %v", calls.Load(), kinds)
	}
	const skillCache = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SKILL_CACHE
	const repoCache = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_REPO_CACHE
	cache := filepath.Join(conf.ScratchDir, "skill-cache", digest)
	for kind, expected := range map[pb.ManagedArtifactKind]string{skillCache: cache, repoCache: provider.repoPath} {
		view, err := k.ListManagedArtifacts(t.Context(), &pb.ListManagedArtifactsRequest{Kind: &kind, Limit: 1})
		if err != nil || len(view.GetArtifacts()) != 1 || view.GetArtifacts()[0].GetPath() != expected || !view.GetArtifacts()[0].GetExistsOnDisk() {
			t.Fatalf("cache inventory for %s: %v, %v", kind, view, err)
		}
	}
	aged := time.Now().Add(-time.Hour)
	if err := os.Chtimes(cache, aged, aged); err != nil {
		t.Fatal(err)
	}
	runGC := func(worktrees, dry bool) *pb.RunGCResponse {
		t.Helper()
		got, err := k.RunGC(t.Context(), &pb.RunGCRequest{OlderThanSeconds: 60, PruneWorktrees: worktrees, DryRun: dry})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := runGC(false, false); got.GetPrunedSkillCaches() != 0 || got.GetPrunedRepoCaches() != 0 || len(provider.dry) != 0 {
		t.Fatalf("GC pruned an active skill or unrequested repo cache: %v", got)
	}
	for _, run := range runs {
		if _, err := k.CancelRun(t.Context(), run.GetRunId(), "", "finished with skill", false); err != nil {
			t.Fatal(err)
		}
	}
	if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{Skills: spec.GetSkills()}); err != nil {
		t.Fatal(err)
	}
	if got := runGC(false, false); got.GetPrunedSkillCaches() != 0 {
		t.Fatalf("GC pruned active capability bundle cache: %v", got)
	}
	if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{}); err != nil {
		t.Fatal(err)
	}
	if got := runGC(true, true); got.GetPrunedSkillCaches() != 1 || got.GetPrunedRepoCaches() != 1 ||
		got.GetFreedBytes() != int64(len("# Test")+17) || !slices.Contains(got.GetWarnings(), "repository cache test warning") {
		t.Fatalf("dry-run cache GC: %v", got)
	}
	if _, err := os.Stat(cache); err != nil {
		t.Fatal(err)
	}
	if got := runGC(true, false); got.GetPrunedSkillCaches() != 1 || got.GetPrunedRepoCaches() != 1 || !slices.Equal(provider.dry, []bool{true, false}) {
		t.Fatalf("cache GC: %v, repo calls %v", got, provider.dry)
	}
	if _, err := os.Stat(cache); !os.IsNotExist(err) {
		t.Fatalf("stale cache survived GC: %v", err)
	}
}
