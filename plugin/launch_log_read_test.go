package plugin

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/wire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func readPage() api.LaunchLogResponse {
	return api.LaunchLogResponse{Records: []api.LaunchLogRecord{{Sequence: 7, Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC), Source: api.LogSourceStdout, Data: []byte{0, 255, 0xe2, 0x82, 0xac}}}, NextPageToken: "\xff\x00tail", HasMore: true, Finalized: true, Incomplete: true}
}
func TestLaunchLogReadRequest(t *testing.T) {
	for _, q := range []api.LaunchLogRequest{{LaunchID: "a"}, {LaunchID: strings.Repeat("Z", 128), PageSize: 1, PageToken: strings.Repeat("\xff", 16384)}, {LaunchID: "a._-09", PageSize: 100}} {
		if e := validateLaunchLogRead(&q); e != nil || q.PageSize < 1 {
			t.Fatal(q, e)
		}
	}
	for _, q := range []api.LaunchLogRequest{{}, {LaunchID: "a b"}, {LaunchID: "\xff"}, {LaunchID: strings.Repeat("a", 129)}, {LaunchID: "a", PageSize: -1}, {LaunchID: "a", PageSize: 101}, {LaunchID: "a", PageToken: strings.Repeat("x", 16385)}} {
		if !errors.Is(validateLaunchLogRead(&q), api.ErrLaunchLogInvalidRequest) {
			t.Fatal(q)
		}
	}
}
func TestLaunchLogReadRoundTripAndOwnership(t *testing.T) {
	for _, estimate := range []*int64{nil, int64ptr(0), int64ptr(1 << 40), int64ptr(math.MaxInt64)} {
		for _, source := range []api.LogSource{api.LogSourceLaunch, api.LogSourceStdout, api.LogSourceStderr, api.LogSourceCombined} {
			v := readPage()
			v.EstimatedTotalSizeBytes = estimate
			v.Records[0].Source = source
			w, e := toLaunchLogRead(v, 1)
			if e != nil {
				t.Fatal(e)
			}
			b, e := proto.Marshal(w)
			if e != nil {
				t.Fatal(e)
			}
			decoded := new(wire.LaunchLogReadResponse)
			if e = proto.Unmarshal(b, decoded); e != nil {
				t.Fatal(e)
			}
			got, e := fromLaunchLogRead(decoded, 1)
			if e != nil || !reflect.DeepEqual(v, got) {
				t.Fatal(v, got, e)
			}
			got.Records[0].Data[0] = 42
			if w.Records[0].Data[0] != 0 || v.Records[0].Data[0] != 0 {
				t.Fatal("shared payload")
			}
			w.Records[0].Data[1] = 42
			if v.Records[0].Data[1] != 255 {
				t.Fatal("shared native payload")
			}
			if estimate != nil {
				*got.EstimatedTotalSizeBytes = -2
				*w.EstimatedTotalSizeBytes = -3
				if *estimate < 0 {
					t.Fatal("shared estimate")
				}
			}
		}
	}
	v, e := fromLaunchLogRead(&wire.LaunchLogReadResponse{NextPageToken: []byte("tail")}, 100)
	if e != nil || v.Records == nil {
		t.Fatal(v, e)
	}
}
func int64ptr(n int64) *int64 { return &n }
func TestLaunchLogReadRejectsMalformed(t *testing.T) {
	for name, edit := range map[string]func(*api.LaunchLogResponse){
		"missing token": func(v *api.LaunchLogResponse) { v.NextPageToken = "" }, "long token": func(v *api.LaunchLogResponse) { v.NextPageToken = strings.Repeat("x", 16385) },
		"too many": func(v *api.LaunchLogResponse) { v.Records = append(v.Records, v.Records[0]) }, "empty backlog": func(v *api.LaunchLogResponse) { v.Records = nil },
		"zero sequence": func(v *api.LaunchLogResponse) { v.Records[0].Sequence = 0 }, "source": func(v *api.LaunchLogResponse) { v.Records[0].Source = "unknown" },
		"data": func(v *api.LaunchLogResponse) { v.Records[0].Data = make([]byte, 4097) }, "time": func(v *api.LaunchLogResponse) { v.Records[0].Timestamp = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) },
		"estimate": func(v *api.LaunchLogResponse) { v.EstimatedTotalSizeBytes = int64ptr(-1) },
	} {
		t.Run(name, func(t *testing.T) {
			v := readPage()
			edit(&v)
			if _, e := toLaunchLogRead(v, 1); !errors.Is(e, ErrProtocol) {
				t.Fatal(e)
			}
		})
	}
	v := readPage()
	v.Records = append(v.Records, v.Records[0])
	if _, e := toLaunchLogRead(v, 100); !errors.Is(e, ErrProtocol) {
		t.Fatal("duplicate sequence", e)
	}
	for name, edit := range map[string]func(*wire.LaunchLogReadResponse){
		"nil record": func(v *wire.LaunchLogReadResponse) { v.Records[0] = nil }, "missing timestamp": func(v *wire.LaunchLogReadResponse) { v.Records[0].Timestamp = nil },
		"timestamp": func(v *wire.LaunchLogReadResponse) { v.Records[0].Timestamp = &timestamppb.Timestamp{Nanos: -1} }, "estimate": func(v *wire.LaunchLogReadResponse) { v.EstimatedTotalSizeBytes = int64ptr(-1) },
		"missing token": func(v *wire.LaunchLogReadResponse) { v.NextPageToken = nil }, "long token": func(v *wire.LaunchLogReadResponse) { v.NextPageToken = make([]byte, 16385) },
		"excess": func(v *wire.LaunchLogReadResponse) { v.Records = append(v.Records, v.Records[0]) }, "empty backlog": func(v *wire.LaunchLogReadResponse) { v.Records = nil },
		"sequence": func(v *wire.LaunchLogReadResponse) { v.Records[0].Sequence = 0 }, "source": func(v *wire.LaunchLogReadResponse) { v.Records[0].Source = "?" }, "data": func(v *wire.LaunchLogReadResponse) { v.Records[0].Data = make([]byte, 4097) },
	} {
		t.Run("wire/"+name, func(t *testing.T) {
			v, _ := toLaunchLogRead(readPage(), 1)
			edit(v)
			got, e := fromLaunchLogRead(v, 1)
			if !errors.Is(e, ErrProtocol) || !reflect.DeepEqual(got, api.LaunchLogResponse{}) {
				t.Fatal(got, e)
			}
		})
	}
	if _, e := fromLaunchLogRead(nil, 100); !errors.Is(e, ErrProtocol) {
		t.Fatal(e)
	}
}
func TestLaunchLogReadErrors(t *testing.T) {
	for _, v := range launchLogErrorClasses {
		native := fmt.Errorf("private backend detail: %w", v.err)
		w := launchLogReadError(native)
		w.Text = []byte("unrelated text")
		got := fromLaunchLogReadError(w)
		if !errors.Is(got, v.err) || got.Error() != "unrelated text" {
			t.Fatal(got)
		}
	}
	for _, text := range []string{"", api.ErrLaunchLogNotFound.Error(), api.ErrLaunchLogUnsupported.Error()} {
		w := launchLogReadError(errors.New(text))
		got, e := fromLaunchLogRead(&wire.LaunchLogReadResponse{Error: w, Records: []*wire.LaunchLogReadRecord{nil}}, 1)
		if e == nil || e.Error() != text || errors.Is(e, api.ErrLaunchLogNotFound) || errors.Is(e, api.ErrLaunchLogUnsupported) || !reflect.DeepEqual(got, api.LaunchLogResponse{}) {
			t.Fatal(got, e)
		}
	}
	if !errors.Is(fromLaunchLogReadError(&wire.MethodError{Class: "future"}), ErrProtocol) {
		t.Fatal("unknown class accepted")
	}
	if !errors.Is(fromLaunchLogReadError(launchLogReadError(errors.Join(context.Canceled, errors.New("detail")))), context.Canceled) {
		t.Fatal("cancellation lost")
	}
}
