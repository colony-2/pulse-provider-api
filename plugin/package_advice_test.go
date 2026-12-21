package plugin

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	packages "github.com/colony-2/c2j-packages"
	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type adviceSubmitClient struct {
	wire.ProviderClient
	attempts []*wire.SubmitRequest
	edit     func(*wire.SubmitRequest)
	lose     bool
}

func (client *adviceSubmitClient) Submit(ctx context.Context, req *wire.SubmitRequest, opts ...grpc.CallOption) (*wire.SubmitResponse, error) {
	client.attempts = append(client.attempts, proto.Clone(req).(*wire.SubmitRequest))
	if client.edit != nil {
		client.edit(req)
	}
	response, err := client.ProviderClient.Submit(ctx, req, opts...)
	if client.lose && err == nil {
		return nil, status.Error(codes.Unavailable, "test: lost Submit response")
	}
	return response, err
}

func observeAdviceSubmit(peer *sessionCaller) *adviceSubmitClient {
	client := &adviceSubmitClient{ProviderClient: peer.current.rpc}
	peer.current.rpc = client
	return client
}

func recordAdviceDispatch(native *reverseProvider) <-chan []api.Launch {
	delivered := make(chan []api.Launch, 8)
	native.submit = func(_ context.Context, launches []api.Launch) ([]api.Submission, error) {
		delivered <- launches
		results := make([]api.Submission, 0, len(launches))
		for _, launch := range launches {
			results = append(results, api.Submission{LaunchID: launch.LaunchID, Status: api.Accepted})
		}
		return results, nil
	}
	return delivered
}

func checkAdviceDispatch(t *testing.T, client *adviceSubmitClient, native *reverseProvider, delivered <-chan []api.Launch, want []api.Launch) {
	t.Helper()
	if len(client.attempts) != 1 || native.calls.Load() != 1 {
		t.Fatalf("Submit attempts=%d; native invocations=%d; want one each", len(client.attempts), native.calls.Load())
	}
	if got := <-delivered; !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered launches:\n got %#v\nwant %#v", got, want)
	}
}

func checkAdviceAccepted(t *testing.T, results []api.Submission, err error, want []api.Launch) {
	t.Helper()
	if err != nil || len(results) != len(want) {
		t.Fatal(results, err)
	}
	for index, launch := range want {
		if results[index].LaunchID != launch.LaunchID || results[index].Status != api.Accepted {
			t.Fatal(results)
		}
	}
}

func TestSubmitPackageAdvice(t *testing.T) {
	ordered := &packages.Block{
		Refs:   []string{"nix:A", "uv:B", "nix:A"},
		Python: &packages.Python{Dependencies: []string{"one", "two", "one"}},
	}
	for _, test := range []struct {
		name   string
		input  *packages.Block
		inject string
		want   *packages.Block
	}{
		{name: "absent"},
		{name: "ordered-repeats-and-ignored", input: ordered, want: ordered},
		{name: "omitted-python", input: &packages.Block{Refs: ordered.Refs}, want: &packages.Block{Refs: ordered.Refs}},
		{name: "empty-python", input: &packages.Block{Python: &packages.Python{}}, want: &packages.Block{Python: &packages.Python{Dependencies: []string{}}}},
		{name: "empty-block", input: &packages.Block{}, want: &packages.Block{}},
		{name: "invalid-outbound", input: &packages.Block{Refs: []string{"pnpm:old"}}},
		{name: "malformed-inbound", inject: `{"refs":`},
		{name: "invalid-inbound", inject: `{"refs":["pnpm:old"]}`},
		{name: "additive-inbound", inject: `{"refs":["nix:A"],"python":{"future":5},"future":true}`, want: &packages.Block{Refs: []string{"nix:A"}, Python: &packages.Python{Dependencies: []string{}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			peer, _, native := logHarness(t, LogOptions{})
			client := observeAdviceSubmit(peer)
			if test.inject != "" {
				client.edit = func(req *wire.SubmitRequest) { req.Launches[0].Packages = []byte(test.inject) }
			}
			delivered := recordAdviceDispatch(native)
			launches := launches("first", "second")
			launches[0].Packages, launches[1].Packages = test.input, ordered
			want := append([]api.Launch(nil), launches...)
			want[0].Packages = test.want
			results, _, err := peer.Submit(t.Context(), launches, api.SubmitOptions{})
			checkAdviceAccepted(t, results, err, want)
			checkAdviceDispatch(t, client, native, delivered, want)
			if (len(client.attempts[0].Launches[0].Packages) > 0) != (test.input != nil && test.want != nil) || launches[0].Packages != test.input {
				t.Fatal("incorrect wire presence or caller launch mutated")
			}
		})
	}
}

func TestSubmitPackageAdviceBudget(t *testing.T) {
	for _, name := range []string{"discard-only-oversize", "exact-limit", "escaped-exact-limit", "bare-oversize"} {
		t.Run(name, func(t *testing.T) {
			peer, server, native := logHarness(t, LogOptions{})
			server.negotiated = false
			const offer = 4096
			negotiated, err := peer.current.rpc.Negotiate(t.Context(), &wire.Negotiation{Protocol: Protocol, Required: semantics, MaxMessageBytes: offer, ShutdownNanos: int64(time.Second)})
			if err != nil || negotiated.GetMaxMessageBytes() != 1024 {
				t.Fatal(negotiated, err)
			}
			limit := int(negotiated.GetMaxMessageBytes())
			peer.current.limit = limit
			client := observeAdviceSubmit(peer)
			delivered := recordAdviceDispatch(native)
			const duration = time.Minute
			options := api.SubmitOptions{Listener: &api.ListenOptions{Context: t.Context(), Duration: duration, OnLog: func(context.Context, api.LaunchLog) error { return nil }}}
			input := launches("first", "second")
			bare := &wire.SubmitRequest{Invocation: 1, Listen: true, DurationNanos: int64(duration), Registration: []byte("s-1-1")}
			for _, launch := range input {
				converted, err := toLaunch(launch)
				if err != nil {
					t.Fatal(err)
				}
				bare.Launches = append(bare.Launches, converted)
			}
			first := bare.Launches[0]
			bareFirst, bareSize := proto.Size(first), proto.Size(bare)
			if bareFirst >= 128 || bareSize >= limit {
				t.Fatal("fixture no longer crosses the embedded length boundary", bareFirst, bareSize)
			}
			padding := limit - bareSize - len(`{"refs":["nix:"]}`) - 4
			ref := "nix:" + strings.Repeat("a", padding)
			if name == "escaped-exact-limit" {
				ref = "nix:" + strings.Repeat("a", padding-6) + "<"
			}
			block := &packages.Block{Refs: []string{ref}}
			first.Packages, err = packages.EncodeAdvice(block)
			if err != nil || proto.Size(bare) != limit || proto.Size(first) < 128 {
				t.Fatal("fixture: expected exact fit including framing", proto.Size(bare), err)
			}
			input[0].Packages = block
			want := append([]api.Launch(nil), input...)
			if name == "discard-only-oversize" {
				block.Refs[0] += "a"
				want[0].Packages = nil
				input[1].Packages = &packages.Block{Python: &packages.Python{}}
				want[1].Packages = &packages.Block{Python: &packages.Python{Dependencies: []string{}}}
			} else if name == "bare-oversize" {
				input[0].Lease = api.Lease(strings.Repeat("x", limit))
			}
			results, sub, err := peer.Submit(t.Context(), input, options)
			if sub != nil {
				defer sub.Stop()
			}
			if name == "bare-oversize" {
				if !errors.Is(err, ErrTooLarge) || len(client.attempts) != 0 || native.calls.Load() != 0 {
					t.Fatal(results, err, len(client.attempts), native.calls.Load())
				}
				return
			}
			checkAdviceAccepted(t, results, err, want)
			checkAdviceDispatch(t, client, native, delivered, want)
			sent := client.attempts[0]
			if size := proto.Size(sent); size > limit || (strings.HasSuffix(name, "exact-limit") && size != limit) || !sent.Listen || sent.Stopped || len(sent.Registration) == 0 {
				t.Fatalf("unexpected submitted envelope: size=%d listener=%t stopped=%t registration=%q", size, sent.Listen, sent.Stopped, sent.Registration)
			}
		})
	}
}

func TestSubmitPackageAdvicePreflight(test *testing.T) {
	for name, block := range map[string]*packages.Block{
		"empty":        {},
		"empty-python": {Python: &packages.Python{}},
		"refs":         {Refs: []string{"nix:A", "uv:B", "nix:A"}},
		"escaped-refs": {Refs: []string{"nix:<A&>\u2028\"[]", "uv:\\é\u007f"}},
		"escaped-python": {Python: &packages.Python{
			RequiresPython: ">=3.14\u2029",
			Dependencies:   []string{"x\b\f\n\r\t\x01\"<>\\&\u2028\u2029é🤖", ""},
		}},
		"combined": {Refs: []string{"nix:<A>"}, Python: &packages.Python{Dependencies: []string{"", "pkg"}}},
	} {
		test.Run(name, func(test *testing.T) {
			payload, err := packages.EncodeAdvice(block)
			if err != nil {
				test.Fatal(err)
			}
			want := len(payload)
			work := maxPackageAdviceWork
			if size, fits := packageAdviceJSONSize(block, want, &work); !fits || size != want {
				test.Fatalf("estimated size=%d, fits=%t, actual payload=%q", size, fits, payload)
			}
			if _, fits := packageAdviceJSONSize(block, want-1, &work); fits {
				test.Fatalf("payload incorrectly fits one byte less: %q", payload)
			}
		})
	}
	work := maxPackageAdviceWork
	if _, fits := packageAdviceJSONSize(nil, 100, &work); fits {
		test.Fatal("nil advice must contribute no payload")
	}
}

func TestSubmitPackageAdviceOversizeKeepsAdmissionDeadline(test *testing.T) {
	peer, server, native := logHarness(test, LogOptions{})
	server.negotiated = false
	negotiated, err := peer.current.rpc.Negotiate(test.Context(), &wire.Negotiation{Protocol: Protocol, Required: semantics, MaxMessageBytes: 4096, ShutdownNanos: int64(time.Second)})
	if err != nil || negotiated.GetMaxMessageBytes() != 1024 {
		test.Fatal(negotiated, err)
	}
	peer.current.limit = int(negotiated.MaxMessageBytes)
	peer.opts.CallTimeout = 100 * time.Millisecond
	client := observeAdviceSubmit(peer)
	delivered := recordAdviceDispatch(native)
	want := launches("large-ref", "large-python", "large-dependency", "fitting")
	want[3].Packages = &packages.Block{Refs: []string{"nix:keep"}}
	input := append([]api.Launch(nil), want...)
	large := "nix:" + strings.Repeat("x", 32<<20)
	input[0].Packages = &packages.Block{Refs: []string{large, large}}
	input[1].Packages = &packages.Block{Python: &packages.Python{RequiresPython: large}}
	input[2].Packages = &packages.Block{Python: &packages.Python{Dependencies: []string{large}}}
	results, _, err := peer.Submit(test.Context(), input, api.SubmitOptions{})
	if err != nil {
		test.Fatalf("Submit attempts=%d, native invocations=%d, results=%v: %v", len(client.attempts), native.calls.Load(), results, err)
	}
	checkAdviceAccepted(test, results, err, want)
	checkAdviceDispatch(test, client, native, delivered, want)
	for index, launch := range client.attempts[0].Launches {
		if (len(launch.Packages) != 0) != (index == 3) {
			test.Fatalf("unexpected wire advice for launch %d", index)
		}
	}
	test.Log("1 KiB negotiated, 100 ms deadline: oversized advice omitted; one Submit and one native invocation")
}

func TestSubmitPackageAdviceEscapedOversizeKeepsAdmissionDeadline(test *testing.T) {
	peer, server, native := logHarness(test, LogOptions{})
	server.negotiated = false
	server.max = DefaultMessageBytes
	negotiated, err := peer.current.rpc.Negotiate(test.Context(), &wire.Negotiation{Protocol: Protocol, Required: semantics, MaxMessageBytes: DefaultMessageBytes, ShutdownNanos: int64(time.Second)})
	if err != nil || negotiated.GetMaxMessageBytes() != DefaultMessageBytes {
		test.Fatal(negotiated, err)
	}
	peer.current.limit = int(negotiated.MaxMessageBytes)
	peer.opts.CallTimeout = 100 * time.Millisecond
	client := observeAdviceSubmit(peer)
	delivered := recordAdviceDispatch(native)
	want := launches("large-escaped", "fitting")
	want[1].Packages = &packages.Block{Refs: []string{"nix:keep"}}
	input := append([]api.Launch(nil), want...)
	input[0].Packages = &packages.Block{Python: &packages.Python{Dependencies: []string{strings.Repeat("<", 12<<20)}}}
	results, _, err := peer.Submit(test.Context(), input, api.SubmitOptions{})
	if err != nil {
		test.Fatalf("Submit attempts=%d, native invocations=%d, results=%v: %v", len(client.attempts), native.calls.Load(), results, err)
	}
	checkAdviceAccepted(test, results, err, want)
	checkAdviceDispatch(test, client, native, delivered, want)
	if len(client.attempts[0].Launches[0].Packages) != 0 || len(client.attempts[0].Launches[1].Packages) == 0 {
		test.Fatal("unexpected advice presence on the wire")
	}
	test.Log("16 MiB negotiated, 100 ms deadline: expanded advice omitted; one Submit and one native invocation")
}

func TestSubmitPackageAdviceBatchWorkBudget(test *testing.T) {
	peer, server, native := logHarness(test, LogOptions{})
	server.negotiated = false
	server.max = DefaultMessageBytes
	negotiated, err := peer.current.rpc.Negotiate(test.Context(), &wire.Negotiation{Protocol: Protocol, Required: semantics, MaxMessageBytes: DefaultMessageBytes, ShutdownNanos: int64(time.Second)})
	if err != nil || negotiated.GetMaxMessageBytes() != DefaultMessageBytes {
		test.Fatal(negotiated, err)
	}
	peer.current.limit = int(negotiated.MaxMessageBytes)
	peer.opts.CallTimeout = 100 * time.Millisecond
	client := observeAdviceSubmit(peer)
	delivered := recordAdviceDispatch(native)
	oversized := &packages.Block{Python: &packages.Python{Dependencies: []string{strings.Repeat("<", 3<<20)}}}
	fitting := &packages.Block{Refs: []string{"nix:keep"}}
	names := []string{"oversized-first", "fits-after-rejection"}
	for index := range 32 {
		names = append(names, fmt.Sprintf("oversized-%d", index))
	}
	names = append(names, "fits-wire-after-work-exhaustion")
	input := launches(names...)
	for index := range input {
		input[index].Packages = oversized
	}
	input[1].Packages, input[len(input)-1].Packages = fitting, fitting
	want := launches(names...)
	want[1].Packages = fitting

	results, _, err := peer.Submit(test.Context(), input, api.SubmitOptions{})
	if err != nil {
		test.Fatalf("Submit attempts=%d, native invocations=%d: %v", len(client.attempts), native.calls.Load(), err)
	}
	checkAdviceAccepted(test, results, err, want)
	checkAdviceDispatch(test, client, native, delivered, want)
	for index, launch := range client.attempts[0].Launches {
		if (len(launch.Packages) != 0) != (index == 1) {
			test.Fatalf("unexpected wire advice for launch %d", index)
		}
	}
	test.Logf("100 ms deadline: %d launches accepted; Submit attempts=%d, native invocations=%d", len(results), len(client.attempts), native.calls.Load())
}

func TestSubmitPackageAdviceNoReplay(t *testing.T) {
	peer, _, native := logHarness(t, LogOptions{})
	client := observeAdviceSubmit(peer)
	client.lose = true
	delivered := recordAdviceDispatch(native)
	launches := launches("uncertain")
	launches[0].Packages = &packages.Block{Refs: []string{"uv:example"}}
	results, _, err := peer.Submit(t.Context(), launches, api.SubmitOptions{})
	if !errors.Is(err, ErrTransport) || len(results) != 1 || results[0].Status != api.Unknown {
		t.Fatal(results, err)
	}
	checkAdviceDispatch(t, client, native, delivered, launches)
	if len(client.attempts[0].Launches[0].Packages) == 0 {
		t.Fatal("advice was not sent")
	}
}
