package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type readProvider struct {
	*reverseProvider
	read func(context.Context, api.LaunchLogRequest) (api.LaunchLogResponse, error)
}

func (p *readProvider) GetLaunchLog(c context.Context, q api.LaunchLogRequest) (api.LaunchLogResponse, error) {
	return p.read(c, q)
}
func readHarness(t *testing.T, fn func(context.Context, api.LaunchLogRequest) (api.LaunchLogResponse, error)) (*sessionCaller, *server, *reverseProvider) {
	p, s, n := logHarness(t, LogOptions{})
	s.provider = &readProvider{n, fn}
	return p, s, n
}
func retainedTransport(t *testing.T, transport string) (api.ProviderWithLaunchLogs, string) {
	t.Helper()
	if transport == "process" {
		o := options(t, "retained")
		return start(t, o), o.Init.BaseDir
	}
	tr := modeTrust(t, transport, "fixture")
	c := testCollector(t, collectorOptions(tr))
	dir := t.TempDir()
	reverseProcess(t, c.listener.Addr().String(), tr.files(t), dir, "retained", transport)
	return nextSnapshot(t, c, 1).Providers[0].Provider.(api.ProviderWithLaunchLogs), dir
}
func TestLaunchLogTransportModes(t *testing.T) {
	for _, mode := range []string{"process", "mtls", "key-tls", "key-http"} {
		t.Run(mode, func(t *testing.T) {
			p, dir := retainedTransport(t, mode)
			ss, h, e := p.Submit(context.Background(), launches("one"), api.SubmitOptions{})
			if e != nil || h != nil || ss[0].Status != api.Accepted {
				t.Fatal(ss, h, e)
			}
			prep, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one", PageSize: 1})
			if e != nil || prep.Finalized || prep.HasMore || len(prep.Records) != 1 || prep.Records[0].Source != api.LogSourceLaunch || *prep.EstimatedTotalSizeBytes != 9 {
				t.Fatal(prep, e)
			}
			empty, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one", PageToken: prep.NextPageToken})
			if e != nil || empty.Records == nil || len(empty.Records) != 0 || empty.Finalized {
				t.Fatal(empty, e)
			}
			_, listener, e := p.Submit(context.Background(), launches("listened"), api.SubmitOptions{Listener: &api.ListenOptions{Context: context.Background(), OnLog: func(context.Context, api.LaunchLog) error { return nil }}})
			if e != nil || listener == nil {
				t.Fatal(listener, e)
			}
			listener.Stop()
			_ = logWait(t, listener)
			stopped, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "listened"})
			if e != nil || len(stopped.Records) != 1 {
				t.Fatal(stopped, e)
			}
			logFile(t, dir, "log-output")
			logFile(t, dir, "log-finalize")
			eventually(t, func() bool { _, e := os.Stat(filepath.Join(dir, "retained-finalized-one")); return e == nil })
			if e := os.Remove(filepath.Join(dir, "native-one")); e != nil {
				t.Fatal(e)
			}
			tail, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one", PageSize: 1, PageToken: empty.NextPageToken})
			if e != nil || !tail.Finalized || !tail.HasMore || tail.Records[0].Sequence != 2 || *tail.EstimatedTotalSizeBytes != 24 {
				t.Fatal(tail, e)
			}
			all, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one", PageToken: empty.NextPageToken})
			if e != nil || len(all.Records) != 3 || all.HasMore || !all.Finalized || all.Incomplete {
				t.Fatal(all, e)
			}
			for i, r := range all.Records {
				if r.Sequence != uint64(i+2) || !reflect.DeepEqual(r.Data, []byte{0, 255, 0xe2, 0x82, 0xac}) {
					t.Fatal(r)
				}
			}
			for _, c := range []struct {
				id, token string
				want      error
			}{{"missing", "bad", api.ErrLaunchLogNotFound}, {"one", "bad", api.ErrLaunchLogCursor}, {"bad id", "", api.ErrLaunchLogInvalidRequest}} {
				v, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: c.id, PageToken: c.token})
				if !errors.Is(e, c.want) || !reflect.DeepEqual(v, api.LaunchLogResponse{}) {
					t.Fatal(v, e)
				}
			}
			if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "backend"}); e == nil || e.Error() != "" {
				t.Fatal(e)
			}
			canceled, cc := context.WithCancel(context.Background())
			cc()
			if _, e := p.GetLaunchLog(canceled, api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
		})
	}
}
func TestLaunchLogTransportValidationAndUnsupported(t *testing.T) {
	p, s, n := logHarness(t, LogOptions{})
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, api.ErrLaunchLogUnsupported) || n.calls.Load() != 0 {
		t.Fatal(e)
	}
	calls := 0
	s.provider = &readProvider{n, func(_ context.Context, q api.LaunchLogRequest) (api.LaunchLogResponse, error) {
		calls++
		if q.PageSize != 100 {
			t.Error(q)
		}
		return readPage(), nil
	}}
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "bad id"}); !errors.Is(e, api.ErrLaunchLogInvalidRequest) || calls != 0 {
		t.Fatal(e, calls)
	}
	remote, e := p.current.rpc.GetLaunchLog(context.Background(), &wire.LaunchLogReadRequest{LaunchId: []byte("bad id")})
	if e != nil || !errors.Is(fromLaunchLogReadError(remote.Error), api.ErrLaunchLogInvalidRequest) || calls != 0 {
		t.Fatal(remote, e, calls)
	}
	if _, e = p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); e != nil || calls != 1 {
		t.Fatal(e, calls)
	}
}
func TestLaunchLogTransportNativeFailures(t *testing.T) {
	for _, failure := range []error{api.ErrLaunchLogUnsupported, api.ErrLaunchLogNotFound, api.ErrLaunchLogCursor, api.ErrLaunchLogInvalidRequest, context.Canceled, context.DeadlineExceeded, errors.New("")} {
		t.Run(fmt.Sprintf("%v", failure), func(t *testing.T) {
			p, _, _ := readHarness(t, func(context.Context, api.LaunchLogRequest) (api.LaunchLogResponse, error) {
				v := readPage()
				v.NextPageToken = ""
				return v, fmt.Errorf("%w", failure)
			})
			v, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"})
			if e == nil || !reflect.DeepEqual(v, api.LaunchLogResponse{}) {
				t.Fatal(v, e)
			}
			if failure.Error() != "" && !errors.Is(e, failure) {
				t.Fatal(e)
			}
		})
	}
	p, _, _ := readHarness(t, func(context.Context, api.LaunchLogRequest) (api.LaunchLogResponse, error) {
		v := readPage()
		v.EstimatedTotalSizeBytes = int64ptr(-1)
		return v, nil
	})
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, ErrProtocol) {
		t.Fatal(e)
	}
}
func TestLaunchLogTransportBounds(t *testing.T) {
	p, _, _ := readHarness(t, func(context.Context, api.LaunchLogRequest) (api.LaunchLogResponse, error) {
		v := readPage()
		v.Records[0].Data = make([]byte, 4096)
		return v, nil
	})
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, ErrTooLarge) {
		t.Fatal(e)
	}
	// A smaller page changes no provider checkpoint and cannot truncate a record.
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one", PageSize: 1}); !errors.Is(e, ErrTooLarge) {
		t.Fatal(e)
	}
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one", PageToken: strings.Repeat("x", 1024)}); !errors.Is(e, ErrTooLarge) {
		t.Fatal(e)
	}
	// Exercise the remote request envelope rather than the client's precheck.
	_, e := p.current.rpc.GetLaunchLog(context.Background(), &wire.LaunchLogReadRequest{LaunchId: []byte("one"), PageToken: make([]byte, 1024)})
	if !errors.Is(launchLogCallError(context.Background(), p.current, e), ErrTooLarge) {
		t.Fatal(e)
	}
	// Receive boundary against a peer which did not enforce our negotiated limit.
	peer := &readWirePeer{response: &wire.LaunchLogReadResponse{NextPageToken: make([]byte, 2048)}}
	caller := readPeerHarness(t, peer, nil)
	caller.current.limit = 1024
	if _, e := caller.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, ErrTooLarge) {
		t.Fatal(e)
	}
}
func TestLaunchLogTransportCancellationSaturationAndLoss(t *testing.T) {
	for _, ending := range []string{"cancel", "deadline", "loss"} {
		t.Run(ending, func(t *testing.T) {
			entered := make(chan struct{})
			exited := make(chan struct{})
			p, s, n := readHarness(t, func(ctx context.Context, _ api.LaunchLogRequest) (api.LaunchLogResponse, error) {
				close(entered)
				<-ctx.Done()
				close(exited)
				return api.LaunchLogResponse{}, ctx.Err()
			})
			p.permits = make(chan struct{}, 1)
			s.permits = make(chan struct{}, 1)
			n.submitWithLogs = func(_ context.Context, ls []api.Launch, o api.SubmitOptions) ([]api.Submission, api.LogSubscription, error) {
				h := newLogSubscription(logLimits(t), newLogPool(logLimits(t)), ls, *o.Listener)
				return []api.Submission{{LaunchID: "one", Status: api.Accepted}}, h, nil
			}
			// Accepted work and this independent live observation outlast the read.
			_, h, e := p.Submit(context.Background(), launches("one"), api.SubmitOptions{Listener: &api.ListenOptions{Context: context.Background(), OnLog: func(context.Context, api.LaunchLog) error { return nil }}})
			if e != nil {
				t.Fatal(e)
			}
			defer h.Stop()
			ctx, cc := context.WithCancel(context.Background())
			defer cc()
			if ending == "deadline" {
				ctx, cc = context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cc()
			}
			done := make(chan error, 1)
			go func() { _, e := p.GetLaunchLog(ctx, api.LaunchLogRequest{LaunchID: "one"}); done <- e }()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("no dispatch")
			}
			if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, ErrSaturated) {
				t.Fatal("local permit", e)
			}
			_, e = p.current.rpc.GetLaunchLog(context.Background(), &wire.LaunchLogReadRequest{LaunchId: []byte("one")})
			if !errors.Is(launchLogCallError(context.Background(), p.current, e), ErrSaturated) {
				t.Fatal("remote permit", e)
			}
			if ending == "cancel" {
				cc()
			}
			if ending == "loss" {
				_ = p.current.conn.Close()
			}
			e = <-done
			switch ending {
			case "cancel":
				if !errors.Is(e, context.Canceled) {
					t.Fatal(e)
				}
			case "deadline":
				if !errors.Is(e, context.DeadlineExceeded) {
					t.Fatal(e)
				}
			case "loss":
				if !errors.Is(e, ErrTransport) {
					t.Fatal(e)
				}
			}
			select {
			case <-exited:
			case <-time.After(time.Second):
				t.Fatal("native read not canceled")
			}
			if n.calls.Load() != 1 {
				t.Fatal("read replayed submission", n.calls.Load())
			}
			if ending != "loss" {
				select {
				case <-h.Done():
					t.Fatal("read canceled listener")
				default:
				}
				eventually(t, func() bool { return len(s.permits) == 0 })
				if _, e := p.GetCapabilities(context.Background()); e != nil {
					t.Fatal("permit leaked", e)
				}
			}
		})
	}
}
func TestLaunchLogTransportReadinessAndStatus(t *testing.T) {
	p, s, n := logHarness(t, LogOptions{})
	s.closing = true
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, ErrUnavailable) {
		t.Fatal(e)
	}
	if n.calls.Load() != 0 {
		t.Fatal("unready dispatch")
	}
	p.mu.Lock()
	p.current = nil
	p.mu.Unlock()
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, ErrUnavailable) {
		t.Fatal(e)
	}
	// Text alone cannot select a structured category.
	g := &generation{ctx: context.Background()}
	if e := launchLogCallError(context.Background(), g, status.Error(codes.Internal, "launch log not found")); !errors.Is(e, ErrTransport) || errors.Is(e, api.ErrLaunchLogNotFound) {
		t.Fatal(e)
	}
}
