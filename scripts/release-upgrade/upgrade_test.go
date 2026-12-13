package releaseupgrade

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var (
	baselineBinary  = flag.String("baseline", "", "path to the binary from the previous release archive")
	candidateBinary = flag.String("candidate", "", "path to the binary from the candidate archive")
)

const message = "agentd release smoke: persisted response"

func TestReleaseUpgrade(t *testing.T) {
	if *baselineBinary == "" && *candidateBinary == "" {
		t.Skip("use scripts/check-release-upgrade.sh with two release archives")
	}
	baseline := resolveBinary(t, *baselineBinary)
	candidate := resolveBinary(t, *candidateBinary)
	profile := newReleaseProfile(t, archiveListenAddr(t))
	oldVersion, newVersion := profile.verifyBuilds(t, baseline, candidate)

	const (
		secretName     = "release-secret"
		originalSecret = "pre-upgrade-vault-secret"
		rotatedSecret  = "post-upgrade-vault-secret"
	)

	oldDaemon := profile.launch(t, baseline, oldVersion)
	original := profile.createRun(t, baseline)
	records := profile.baselineRecords(t, baseline, original)
	profile.mustCallInput(t, baseline, originalSecret, "secret", "set", secretName, "--value-stdin")
	if got := string(profile.mustCall(t, baseline, "secret", "reveal", "--raw", secretName)); got != originalSecret {
		t.Fatal("baseline reveal mismatch")
	}
	oldDaemon.stop(t)
	originalWAL := profile.walDigest(t, records)
	originalToken := readReleaseLocalToken(t, profile.data)
	backup := filepath.Join(profile.home, "pre-upgrade")
	copyProfileData(t, profile.data, backup)
	if readReleaseLocalToken(t, backup) != originalToken {
		t.Fatal("backup changed the local daemon token")
	}
	t.Logf("baseline %s: persisted successful run with %d records and vault secret", oldVersion, len(records))

	newDaemon := profile.launch(t, candidate, newVersion)
	if newDaemon.machineID != oldDaemon.machineID {
		t.Fatal("upgrade changed the profile's machine identity")
	}
	if readReleaseLocalToken(t, profile.data) != originalToken {
		t.Fatal("upgrade changed the local daemon token")
	}
	expected := projectedRecords(records)
	compareTranscript(t, expected, profile.replay(t, baseline, original))
	compareTranscript(t, expected, profile.candidateRecords(t, candidate, original))
	for _, after := range []int{1, len(records) - 3, len(records) - 2, len(records)} {
		compareTranscript(t, expected[after:], profile.resume(t, candidate, records[0].GetStreamId(), uint64(after)))
	}
	if got := string(profile.mustCall(t, candidate, "secret", "reveal", "--raw", secretName)); got != originalSecret {
		t.Fatal("candidate reveal before rotate mismatch")
	}
	profile.mustCallInput(t, candidate, rotatedSecret, "secret", "rotate", secretName, "--value-stdin")
	envelope, err := os.ReadFile(filepath.Join(profile.data, "credentials", "vault", secretName+".secret"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(envelope, []byte("agentd-aead-v1:")) {
		t.Fatal("candidate did not persist the rotated credential as an encrypted envelope")
	}
	if got := string(profile.mustCall(t, candidate, "secret", "reveal", "--raw", secretName)); got != rotatedSecret {
		t.Fatal("candidate reveal after rotate mismatch")
	}
	postUpgrade := profile.createRun(t, candidate)
	newRecords := profile.candidateRecords(t, candidate, postUpgrade)
	verifyNewRun(t, newRecords)
	newDaemon.stop(t)
	if profile.walDigest(t, records) != originalWAL {
		t.Fatal("upgrade rewrote the original WAL")
	}
	newWAL := profile.walDigest(t, newRecords)

	restarted := profile.launch(t, candidate, newVersion)
	if restarted.machineID != oldDaemon.machineID || readReleaseLocalToken(t, profile.data) != originalToken {
		t.Fatal("restart changed profile identity or token")
	}
	compareTranscript(t, expected, profile.candidateRecords(t, candidate, original))
	compareTranscript(t, newRecords, profile.candidateRecords(t, candidate, postUpgrade))
	if string(profile.mustCall(t, candidate, "secret", "reveal", "--raw", secretName)) != rotatedSecret {
		t.Fatal("rotation did not survive restart")
	}
	restarted.stop(t)
	if profile.walDigest(t, records) != originalWAL || profile.walDigest(t, newRecords) != newWAL {
		t.Fatal("restart rewrote WAL payloads")
	}
	t.Logf("candidate %s: both CLIs replayed all %d records, verified cursors, vault rotation, new run and restart with unchanged WAL", newVersion, len(records))

	if err := os.Rename(profile.data, filepath.Join(profile.home, "post-upgrade")); err != nil {
		t.Fatal(err)
	}
	copyProfileData(t, backup, profile.data)
	if readReleaseLocalToken(t, profile.data) != originalToken {
		t.Fatal("rollback changed the local daemon token")
	}
	rollbackDaemon := profile.launch(t, baseline, oldVersion)
	if rollbackDaemon.machineID != oldDaemon.machineID {
		t.Fatal("rollback changed the profile's machine identity")
	}
	compareTranscript(t, records, profile.baselineRecords(t, baseline, original))
	if got := string(profile.mustCall(t, baseline, "secret", "reveal", "--raw", secretName)); got != originalSecret {
		t.Fatal("rollback reveal mismatch")
	}
	var listing pb.ListRunsResponse
	profile.readJSON(t, baseline, &listing, "runs")
	if len(listing.GetRuns()) != 1 || listing.GetRuns()[0].GetRunId() != original {
		t.Fatalf("restored DB should only contain run %s, got %v", original, &listing)
	}
	rollbackDaemon.stop(t)
	if profile.walDigest(t, records) != originalWAL || readReleaseLocalToken(t, profile.data) != originalToken {
		t.Fatal("rollback changed the WAL or token")
	}
	t.Logf("rollback %s: restored the pre-upgrade profile, exact event history, and original vault secret", oldVersion)
}

func resolveBinary(t *testing.T, path string) string {
	t.Helper()
	if path == "" {
		t.Fatal("both baseline and candidate binaries are required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatal(err)
	}
	return abs
}

func (p releaseProfile) createRun(t *testing.T, binary string) string {
	t.Helper()
	out := p.mustCall(t, binary, "--json", "run", "--close-after-turn", "--runtime", "release-acp", "--workdir", p.workspace, "release smoke")
	records := decodeRecords(t, out)
	if len(records) == 0 || records[0].GetRunId() == "" {
		t.Fatalf("run did not return any identified records: %s", out)
	}
	id := records[0].GetRunId()
	if err := retry(t.Context(), 10*time.Second, func(ctx context.Context) error {
		data, err := p.call(ctx, binary, "--json", "status", id)
		if err != nil {
			return err
		}
		var run pb.GetRunResponse
		if err := protojson.Unmarshal(data, &run); err != nil {
			return err
		}
		if run.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
			return fmt.Errorf("run %s state %s", id, run.GetState())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func (p releaseProfile) verifyRun(t *testing.T, binary, id string) *pb.GetRunResponse {
	t.Helper()
	var run pb.GetRunResponse
	p.readJSON(t, binary, &run, "status", id)
	if run.GetRunId() != id || run.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("unexpected persisted run: %v", &run)
	}
	return &run
}

func (p releaseProfile) readJSON(t *testing.T, binary string, msg proto.Message, args ...string) {
	t.Helper()
	data := p.mustCall(t, binary, append([]string{"--json"}, args...)...)
	if err := protojson.Unmarshal(data, msg); err != nil {
		t.Fatalf("decode %v: %v", args, err)
	}
}

func (p releaseProfile) replay(t *testing.T, binary string, selector ...string) []*pb.RecordEnvelope {
	t.Helper()
	return decodeRecords(t, p.mustCall(t, binary, append([]string{"--json", "watch", "--follow=false"}, selector...)...))
}

func decodeRecords(t *testing.T, data []byte) []*pb.RecordEnvelope {
	t.Helper()
	var records []*pb.RecordEnvelope
	lines := bufio.NewScanner(bytes.NewReader(data))
	for lines.Scan() {
		var record pb.RecordEnvelope
		if err := protojson.Unmarshal(lines.Bytes(), &record); err != nil {
			t.Fatalf("decode record: %v", err)
		}
		records = append(records, &record)
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	return records
}

func verifyTranscript(t *testing.T, records []*pb.RecordEnvelope, runID string) {
	t.Helper()
	if len(records) < 2 || records[0].GetStreamId() == "" || records[0].GetSeq() != 1 {
		t.Fatalf("run %s returned an incomplete stream", runID)
	}
	foundMessage := false
	for i, record := range records {
		if record.GetRunId() != runID || record.GetStreamId() != records[0].GetStreamId() || record.GetSeq() != uint64(i+1) {
			t.Fatalf("unexpected record identity or sequence: %v", record)
		}
		foundMessage = foundMessage || record.GetSemanticEvent().GetText() == message
	}
	terminal := records[len(records)-1].GetControlEvent()
	if !foundMessage || terminal.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL || terminal.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("run %s missing the fixture response or successful terminal record", runID)
	}
}

func compareTranscript(t *testing.T, want, got []*pb.RecordEnvelope) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("replayed %d records, want %d", len(got), len(want))
	}
	for i, record := range got {
		if !proto.Equal(record, want[i]) {
			t.Fatalf("replayed record %d changed:\ngot  %v\nwant %v", i+1, record, want[i])
		}
	}
}
