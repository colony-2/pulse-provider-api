package plugin

import (
	"context"
	"errors"
	"math/big"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/testlogstore"
)

func storeRead(t *testing.T, s *testlogstore.Store, id, token string, size int) api.LaunchLogResponse {
	t.Helper()
	v, e := s.Read(context.Background(), api.LaunchLogRequest{LaunchID: id, PageSize: size, PageToken: token})
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func TestLaunchLogStoreLifecycleAndRetention(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := testlogstore.New("scope", func() time.Time { return now })
	s.Create("one")
	empty := storeRead(t, s, "one", "", 1)
	if len(empty.Records) != 0 || empty.Finalized || empty.HasMore || *empty.EstimatedTotalSizeBytes != 0 {
		t.Fatal(empty)
	}
	s.Append("one", api.LogSourceLaunch, []byte("preparing"))
	prep := storeRead(t, s, "one", empty.NextPageToken, 1)
	if prep.Finalized || string(prep.Records[0].Data) != "preparing" {
		t.Fatal(prep)
	}
	// No Submit listener or native compute object exists in the retained store.
	// Detaching a reader and removing compute cannot affect these owned records.
	s.Append("one", api.LogSourceStdout, []byte("running"))
	active := storeRead(t, s, "one", prep.NextPageToken, 1)
	if active.Finalized || active.Records[0].Sequence != 2 {
		t.Fatal(active)
	}
	s.Finalize("one", false)
	backlog := storeRead(t, s, "one", "", 1)
	if !backlog.Finalized || !backlog.HasMore {
		t.Fatal(backlog)
	}
	s.Complete("one")
	now = now.Add(72 * time.Hour)
	s.Prune(72 * time.Hour)
	if v := storeRead(t, s, "one", "", 100); len(v.Records) != 2 || !v.Finalized {
		t.Fatal(v)
	}
	now = now.Add(time.Nanosecond)
	s.Prune(72 * time.Hour)
	if _, e := s.Read(context.Background(), api.LaunchLogRequest{LaunchID: "one", PageToken: "invalid"}); !errors.Is(e, api.ErrLaunchLogNotFound) {
		t.Fatal(e)
	}
	s.Create("empty")
	s.Finalize("empty", false)
	if v := storeRead(t, s, "empty", "", 100); !v.Finalized || len(v.Records) != 0 {
		t.Fatal(v)
	}
	s.Create("capture-loss")
	s.Finalize("capture-loss", true)
	v := storeRead(t, s, "capture-loss", "", 100)
	if !v.Finalized || !v.Incomplete || s.Logs["capture-loss"].Completed != nil {
		t.Fatal("capture finalization changed workload", v)
	}
	s.Append("capture-loss", api.LogSourceStdout, []byte("cannot append"))
	if len(storeRead(t, s, "capture-loss", "", 100).Records) != 0 {
		t.Fatal("finalization reversed")
	}
}
func TestLaunchLogStorePagingRetryAndRestart(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := testlogstore.New("scope", func() time.Time { return now })
	s.Create("one")
	for i := 0; i < 5; i++ {
		s.Append("one", api.LogSourceStdout, []byte{byte(i)})
	}
	first := storeRead(t, s, "one", "", 2)
	if !first.HasMore || first.Records[1].Sequence != 2 {
		t.Fatal(first)
	}
	second := storeRead(t, s, "one", first.NextPageToken, 1)
	retry := storeRead(t, s, "one", first.NextPageToken, 3)
	if second.Records[0].Sequence != 3 || retry.Records[0].Sequence != 3 || retry.Records[2].Sequence != 5 {
		t.Fatal(second, retry)
	}
	s.Append("one", api.LogSourceStderr, []byte("new"))
	token := first.NextPageToken
	var sequences []uint64
	for {
		v := storeRead(t, s, "one", token, 2)
		for _, r := range v.Records {
			sequences = append(sequences, r.Sequence)
		}
		token = v.NextPageToken
		if !v.HasMore {
			break
		}
	}
	if !reflect.DeepEqual(sequences, []uint64{3, 4, 5, 6}) {
		t.Fatal(sequences)
	}
	tail := storeRead(t, s, "one", token, 2)
	if len(tail.Records) != 0 || tail.Finalized {
		t.Fatal(tail)
	}
	s.Append("one", api.LogSourceCombined, []byte("later"))
	later := storeRead(t, s, "one", tail.NextPageToken, 2)
	if len(later.Records) != 1 || later.Records[0].Sequence != 7 {
		t.Fatal(later)
	}
	s.Finalize("one", false)
	path := filepath.Join(t.TempDir(), "store.json")
	if e := s.Save(path); e != nil {
		t.Fatal(e)
	}
	reopened, e := testlogstore.Open(path, func() time.Time { return now })
	if e != nil {
		t.Fatal(e)
	}
	got := storeRead(t, reopened, "one", first.NextPageToken, 100)
	if !got.Finalized || got.Records[0].Sequence != 3 || len(got.Records) != 5 {
		t.Fatal(got)
	}
	got.Records[0].Data[0] = 99
	*got.EstimatedTotalSizeBytes = -1
	fresh := storeRead(t, reopened, "one", first.NextPageToken, 100)
	if fresh.Records[0].Data[0] == 99 || *fresh.EstimatedTotalSizeBytes < 0 {
		t.Fatal("storage alias")
	}
}
func TestLaunchLogStoreCursorAndGaps(t *testing.T) {
	s := testlogstore.New("scope", time.Now)
	s.Create("one")
	s.Create("two")
	s.Append("one", api.LogSourceLaunch, []byte("a"))
	first := storeRead(t, s, "one", "", 1)
	s.Append("one", api.LogSourceStdout, []byte("b"))
	s.Append("one", api.LogSourceStderr, []byte("c"))
	s.Trim("one", 3)
	trimmed := storeRead(t, s, "one", "", 100)
	if !trimmed.Incomplete || trimmed.Records[0].Sequence != 3 {
		t.Fatal(trimmed)
	}
	for _, q := range []api.LaunchLogRequest{{LaunchID: "one", PageToken: first.NextPageToken}, {LaunchID: "two", PageToken: first.NextPageToken}, {LaunchID: "one", PageToken: "malformed"}} {
		if _, e := s.Read(context.Background(), q); !errors.Is(e, api.ErrLaunchLogCursor) {
			t.Fatal(q, e)
		}
	}
	other := testlogstore.New("other scope", time.Now)
	other.Create("one")
	if _, e := other.Read(context.Background(), api.LaunchLogRequest{LaunchID: "one", PageToken: trimmed.NextPageToken}); !errors.Is(e, api.ErrLaunchLogCursor) {
		t.Fatal(e)
	}
	if _, e := s.Read(context.Background(), api.LaunchLogRequest{LaunchID: "missing", PageToken: "bad"}); !errors.Is(e, api.ErrLaunchLogNotFound) {
		t.Fatal(e)
	}
}
func TestLaunchLogStoreEstimates(t *testing.T) {
	s := testlogstore.New("scope", time.Now)
	s.Create("one")
	for _, source := range []api.LogSource{api.LogSourceLaunch, api.LogSourceStdout, api.LogSourceStderr, api.LogSourceCombined} {
		s.Append("one", source, []byte{0, 255, 0xe2, 0x82, 0xac})
	}
	first := storeRead(t, s, "one", "", 1)
	if *first.EstimatedTotalSizeBytes != 20 {
		t.Fatal(first)
	}
	second := storeRead(t, s, "one", first.NextPageToken, 1)
	if *second.EstimatedTotalSizeBytes != 20 {
		t.Fatal(second)
	}
	s.Append("one", api.LogSourceStdout, []byte("growth"))
	grown := storeRead(t, s, "one", first.NextPageToken, 1)
	if *grown.EstimatedTotalSizeBytes != 26 {
		t.Fatal(grown)
	}
	s.Finalize("one", false)
	for _, value := range []struct {
		n       *big.Int
		unknown bool
		want    *int64
	}{
		{big.NewInt(1 << 40), false, int64ptr(1 << 40)}, {big.NewInt(0), false, int64ptr(0)},
		{nil, true, nil}, // unavailable/independently failed metadata
		{new(big.Int).Lsh(big.NewInt(1), 64), false, nil}, // backend total overflows int64
		{big.NewInt(2), false, int64ptr(2)},
	} {
		s.SetEstimate("one", value.n, value.unknown)
		v := storeRead(t, s, "one", first.NextPageToken, 1)
		if !reflect.DeepEqual(v.EstimatedTotalSizeBytes, value.want) || v.NextPageToken != grown.NextPageToken || v.HasMore != grown.HasMore || !v.Finalized || v.Incomplete {
			t.Fatal(v)
		}
	}
	s.SetEstimate("one", nil, false)
	s.Trim("one", 2)
	v := storeRead(t, s, "one", first.NextPageToken, 1)
	if *v.EstimatedTotalSizeBytes != 21 || !v.Finalized || !v.Incomplete {
		t.Fatal(v)
	}
}
