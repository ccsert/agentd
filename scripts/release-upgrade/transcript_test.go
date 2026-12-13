package releaseupgrade

import (
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"net/url"
	"path/filepath"
	"strconv"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"
)

const (
	terminalKind     = pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
	runtimeEndedKind = pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED
	closedKind       = pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED
)

func (p releaseProfile) resume(t *testing.T, binary, stream string, after uint64) []*pb.RecordEnvelope {
	t.Helper()
	return p.replay(t, binary, "--stream", stream, "--after-seq", strconv.FormatUint(after, 10))
}

// Only the old daemon may end watch at the driver's terminal record. Use
// status.latest_seq as a bound and require contiguous progress on every call.
func readBaseline(run *pb.GetRunResponse, read func(uint64) []*pb.RecordEnvelope) ([]*pb.RecordEnvelope, error) {
	if run.GetRunId() == "" || run.GetStreamId() == "" || run.GetLatestSeq() == 0 {
		return nil, fmt.Errorf("missing run identity or cursor")
	}
	var records []*pb.RecordEnvelope
	for uint64(len(records)) < run.GetLatestSeq() {
		page := read(uint64(len(records)))
		if len(page) == 0 {
			return nil, fmt.Errorf("no progress at %d/%d", len(records), run.GetLatestSeq())
		}
		for _, r := range page {
			next := uint64(len(records)) + 1
			if r.GetRunId() != run.GetRunId() || r.GetStreamId() != run.GetStreamId() || r.GetSeq() != next || next > run.GetLatestSeq() {
				return nil, fmt.Errorf("unexpected identity or cursor at %d/%d", next, run.GetLatestSeq())
			}
			records = append(records, r)
		}
		if uint64(len(records)) < run.GetLatestSeq() && records[len(records)-1].GetControlEvent().GetKind() != terminalKind {
			return nil, fmt.Errorf("premature end without legacy terminal at %d", len(records))
		}
	}
	return records, nil
}

func (p releaseProfile) baselineRecords(t *testing.T, binary, id string) []*pb.RecordEnvelope {
	t.Helper()
	run := p.verifyRun(t, binary, id)
	records, err := readBaseline(run, func(after uint64) []*pb.RecordEnvelope {
		if after == 0 {
			return p.replay(t, binary, id)
		}
		return p.resume(t, binary, run.GetStreamId(), after)
	})
	if err != nil {
		t.Fatal(err)
	}
	verifyTranscript(t, records, id)
	return records
}

// Keep rollback expectations untouched. Only a non-final RUN_TERMINAL
// changes its kind on replay. Every other field must survive the upgrade.
func projectedRecords(records []*pb.RecordEnvelope) []*pb.RecordEnvelope {
	result := append([]*pb.RecordEnvelope(nil), records...)
	for i, r := range records {
		if i+1 < len(records) && r.GetControlEvent().GetKind() == terminalKind {
			result[i] = proto.CloneOf(r)
			result[i].GetControlEvent().Kind = runtimeEndedKind
		}
	}
	return result
}

func (p releaseProfile) candidateRecords(t *testing.T, binary, id string) []*pb.RecordEnvelope {
	t.Helper()
	run := p.verifyRun(t, binary, id)
	records := p.replay(t, binary, id)
	verifyTranscript(t, records, id)
	n := len(records)
	if run.GetLatestSeq() != uint64(n) || records[0].GetStreamId() != run.GetStreamId() {
		t.Fatalf("watch returned %d records for run %s, want stream %s through %d", n, id, run.GetStreamId(), run.GetLatestSeq())
	}
	for _, r := range records[:n-1] {
		if r.GetControlEvent().GetKind() == terminalKind {
			t.Fatalf("premature terminal at %d", r.GetSeq())
		}
	}
	return records
}

// Compare exact serialized payloads from the stopped fixture DB. A successful
// client-side projection alone cannot rule out rewriting the original WAL.
func (p releaseProfile) walDigest(t *testing.T, records []*pb.RecordEnvelope) [sha256.Size]byte {
	t.Helper()
	path := filepath.ToSlash(filepath.Join(p.data, "state.db"))
	if path[0] != '/' {
		path = "/" + path
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryContext(t.Context(), "SELECT seq,payload_proto FROM event_wal WHERE stream_id=? ORDER BY seq LIMIT ?", records[0].GetStreamId(), len(records)+1)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	h := sha256.New()
	count := 0
	for rows.Next() {
		var seq uint64
		var b []byte
		if err := rows.Scan(&seq, &b); err != nil {
			t.Fatal(err)
		}
		var envelope pb.RecordEnvelope
		if err := proto.Unmarshal(b, &envelope); err != nil {
			t.Fatal(err)
		}
		if count >= len(records) || seq != uint64(count+1) || !proto.Equal(records[count], &envelope) {
			t.Fatalf("persisted WAL differs from original transcript at %d", seq)
		}
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(b))))
		h.Write(b)
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != len(records) {
		t.Fatalf("WAL has %d records, want %d", count, len(records))
	}
	return [sha256.Size]byte(h.Sum(nil))
}

func TestReadBaseline(t *testing.T) {
	run := &pb.GetRunResponse{RunId: "run", StreamId: "stream", LatestSeq: 10}
	var records []*pb.RecordEnvelope
	for seq := uint64(1); seq <= 10; seq++ {
		r := &pb.RecordEnvelope{RunId: "run", StreamId: "stream", Seq: seq}
		if seq == 8 || seq == 10 {
			r.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: terminalKind}}
		}
		records = append(records, r)
	}
	for _, end := range []int{8, 10} {
		got, err := readBaseline(run, func(after uint64) []*pb.RecordEnvelope {
			if after == 0 {
				return records[:end]
			}
			if after != 8 {
				t.Fatalf("unexpected cursor %d", after)
			}
			return records[after:]
		})
		if err != nil {
			t.Fatal(err)
		}
		compareTranscript(t, records, got)
		projected := projectedRecords(got)
		if projected[7].GetControlEvent().GetKind() != runtimeEndedKind || projected[9].GetControlEvent().GetKind() != terminalKind || records[7].GetControlEvent().GetKind() != terminalKind {
			t.Fatal("incorrect legacy projection")
		}
	}
	for name, tail := range map[string][]*pb.RecordEnvelope{
		"stall": nil, "duplicate": records[7:], "gap": records[9:],
		"overflow":     {records[8], records[9], {Seq: 11, RunId: "run", StreamId: "stream"}},
		"wrong stream": {{Seq: 9, RunId: "run", StreamId: "other"}, records[9]},
		"wrong run":    {{Seq: 9, RunId: "other", StreamId: "stream"}, records[9]},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readBaseline(run, func(after uint64) []*pb.RecordEnvelope {
				if after == 0 {
					return records[:8]
				}
				return tail
			})
			if err == nil {
				t.Fatal("accepted invalid baseline")
			}
		})
	}
}

// A legacy driver could finish without producing a separate session-close
// record. Require the new shape only for runs created by this candidate.
func verifyNewRun(t *testing.T, records []*pb.RecordEnvelope) {
	t.Helper()
	n := len(records)
	if n < 3 || records[n-3].GetControlEvent().GetKind() != runtimeEndedKind || records[n-2].GetControlEvent().GetKind() != closedKind {
		t.Fatal("missing ordered ACP runtime end and session close before terminal")
	}
}
