package releaseupgrade

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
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
	profile := newReleaseProfile(t)
	oldVersion := profile.version(t, baseline)
	newVersion := profile.version(t, candidate)
	if newVersion == oldVersion {
		t.Fatalf("baseline and candidate both report %s", oldVersion)
	}

	const (
		secretName     = "release-secret"
		originalSecret = "pre-upgrade-vault-secret"
		rotatedSecret  = "post-upgrade-vault-secret"
	)

	oldDaemon := profile.launch(t, baseline, oldVersion)
	original := profile.createRun(t, baseline)
	records := profile.replay(t, baseline, original)
	verifyTranscript(t, records, original)
	profile.mustCallInput(t, baseline, originalSecret, "secret", "set", secretName, "--value-stdin")
	if got := string(profile.mustCall(t, baseline, "secret", "reveal", "--raw", secretName)); got != originalSecret {
		t.Fatalf("baseline reveal = %q, want %q", got, originalSecret)
	}
	oldDaemon.stop(t)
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
	profile.verifyRun(t, candidate, original)
	compareTranscript(t, records, profile.replay(t, baseline, original))
	compareTranscript(t, records, profile.replay(t, candidate, original))
	resumed := profile.replay(t, candidate, "--stream", records[0].GetStreamId(), "--after-seq", strconv.FormatUint(records[0].GetSeq(), 10))
	compareTranscript(t, records[1:], resumed)
	if got := string(profile.mustCall(t, candidate, "secret", "reveal", "--raw", secretName)); got != originalSecret {
		t.Fatalf("candidate reveal before rotate = %q, want %q", got, originalSecret)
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
		t.Fatalf("candidate reveal after rotate = %q, want %q", got, rotatedSecret)
	}
	postUpgrade := profile.createRun(t, candidate)
	verifyTranscript(t, profile.replay(t, candidate, postUpgrade), postUpgrade)
	newDaemon.stop(t)
	t.Logf("candidate %s: both CLIs replayed identical records, cursor resume worked, vault rotation succeeded, and a new run succeeded", newVersion)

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
	profile.verifyRun(t, baseline, original)
	compareTranscript(t, records, profile.replay(t, baseline, original))
	if got := string(profile.mustCall(t, baseline, "secret", "reveal", "--raw", secretName)); got != originalSecret {
		t.Fatalf("rollback reveal = %q, want %q", got, originalSecret)
	}
	var listing pb.ListRunsResponse
	profile.readJSON(t, baseline, &listing, "runs")
	if len(listing.GetRuns()) != 1 || listing.GetRuns()[0].GetRunId() != original {
		t.Fatalf("restored DB should only contain run %s, got %v", original, &listing)
	}
	rollbackDaemon.stop(t)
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

func (p releaseProfile) version(t *testing.T, binary string) string {
	t.Helper()
	data := p.mustCall(t, binary, "--json", "version")
	var result struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(data, &result); err != nil || result.Version == "" {
		t.Fatalf("invalid binary version %s: %v", data, err)
	}
	return result.Version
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

func (p releaseProfile) verifyRun(t *testing.T, binary, id string) {
	t.Helper()
	var run pb.GetRunResponse
	p.readJSON(t, binary, &run, "status", id)
	if run.GetRunId() != id || run.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("unexpected persisted run: %v", &run)
	}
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
