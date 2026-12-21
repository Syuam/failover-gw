package quality

import (
	"path/filepath"
	"testing"
	"time"
)

func TestOutputRanks(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "quality.sqlite"))
	a := Attempt{At: time.Now().UnixMilli(), Stream: true, OutputCount: 2, SecondLimitSec: 5, Reason: "ok"}
	var batch []Attempt
	for i := int64(1); i <= 100; i++ {
		a.SecondMS, a.MaxGapMS = i, 201-i
		batch = append(batch, a)
	}
	// Both cases must be listed even when the maximum gap is below 10s.
	batch[0].SecondMS, batch[0].MaxGapMS = 5001, 5001
	batch[1].HeartbeatMS, batch[1].MaxGapMS = 5001, 5001
	if err := s.write(batch); err != nil {
		t.Fatal(err)
	}
	var r outputReport
	get(t, s, "output=1", &r)
	if r.SecondMS != [3]int64{51, 96, 100} || r.GapMS != [3]int64{150, 195, 5001} ||
		r.Anomalies != 2 || r.Slow != 1 || r.FalseAlive != 1 {
		t.Fatalf("nearest rank and threshold: %+v", r)
	}
}

func TestOutputQuality(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quality.sqlite")
	s := openTest(t, path)
	now := time.Now()
	base := Attempt{At: now.UnixMilli(), Supplier: "S", Channel: "A", Group: "G", Model: "M",
		Stream: true, Reason: "ok", OutputCount: 2, SecondLimitSec: 10}
	for i, ms := range []int64{0, 5000, 10000, 15000, 30000, 30001} {
		a := base
		a.Req, a.SecondMS = string(rune('a'+i)), ms
		a.MaxGapMS = []int64{0, 10000, 30000, 60000, 60001, 30001}[i]
		switch i {
		case 1:
			a.HeartbeatMS = 10000 // equality is not an exceedance
		case 2:
			a.HeartbeatMS = 10001
		case 3:
			a.SecondLimitSec = 15 // use the attempt's snapshot
		}
		s.Record([]Attempt{a})
	}
	single := base
	single.Req, single.OutputCount, single.MS = "single", 1, 90000
	s.Record([]Attempt{single})
	missing := single
	missing.Req, missing.Reason, missing.Interrupted = "chain", "stream", true
	missing.HeartbeatMS, missing.MaxGapMS = 100, 12000
	prev := Attempt{Req: missing.Req, At: missing.At, Channel: "B", Reason: "timeout"}
	s.Record([]Attempt{prev, missing})
	for _, key := range []string{"supplier", "channel", "group", "model", "date", "cancel", "legacy", "nonstream"} {
		a := missing
		a.Req = key
		switch key {
		case "supplier":
			a.Supplier = "other"
		case "channel":
			a.Channel = "other"
		case "group":
			a.Group = "other"
		case "model":
			a.Model = "other"
		case "date":
			a.At = now.Add(-24 * time.Hour).UnixMilli()
		case "cancel":
			a.Reason = "canceled"
		case "legacy":
			a.OutputCount = 0
		case "nonstream":
			a.Stream = false
		}
		s.Record([]Attempt{a})
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, path)
	const filters = "supplier=S&channel=A&group=G&model=M"
	var got outputReport
	get(t, s, filters+"&output=1", &got)
	want := outputReport{Streams: 8, Observed: 6, Missing: 1, Interrupted: 1, FalseAlive: 2, Slow: 2, Anomalies: 5,
		SecondMS: [3]int64{10000, 30001, 30001}, GapMS: [3]int64{12000, 60001, 60001},
		SecondOver: [4]int64{4, 3, 2, 1}, GapOver: [3]int64{5, 3, 1}}
	if got != want {
		t.Fatalf("report: %+v, want %+v", got, want)
	}
	var page struct {
		Items []Attempt
		Total int64
	}
	get(t, s, filters+"&anomalies=1&limit=1", &page)
	if page.Total != want.Anomalies || len(page.Items) != 1 || page.Items[0] != missing {
		t.Fatalf("anomalies: %+v", page)
	}
	get(t, s, "req=chain", &page)
	if len(page.Items) != 2 || page.Items[0] != prev || page.Items[1] != missing {
		t.Fatalf("attempt chain: %+v", page)
	}
	get(t, s, "output=1&channel=other", &got)
	if got.Observed != 0 || got.Missing != 1 || got.SecondMS != [3]int64{} || got.Slow != 0 {
		t.Fatalf("unobserved: %+v", got)
	}
	get(t, s, "output=1&channel=absent", &got)
	if got != (outputReport{}) {
		t.Fatalf("no streams: %+v", got)
	}
}
