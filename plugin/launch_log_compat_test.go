package plugin

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type readWirePeer struct {
	wire.UnimplementedProviderServer
	response *wire.LaunchLogReadResponse
}

func (s *readWirePeer) GetLaunchLog(context.Context, *wire.LaunchLogReadRequest) (*wire.LaunchLogReadResponse, error) {
	return s.response, nil
}
func readPeerHarness(t *testing.T, peer wire.ProviderServer, desc *grpc.ServiceDesc) *sessionCaller {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	if desc == nil {
		wire.RegisterProviderServer(gs, peer)
	} else {
		gs.RegisterService(desc, peer)
	}
	go gs.Serve(listener)
	conn, e := grpc.NewClient("passthrough:///legacy", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if e != nil {
		t.Fatal(e)
	}
	ctx, cc := context.WithCancel(context.Background())
	g := &generation{id: 1, limit: 1 << 20, rpc: wire.NewProviderClient(conn), ctx: ctx, cancel: cc, conn: conn}
	p := &sessionCaller{opts: StartOptions{CallTimeout: time.Second}, ctx: ctx, cancel: cc, current: g, permits: make(chan struct{}, 4)}
	t.Cleanup(func() { cc(); gs.Stop(); _ = conn.Close(); _ = listener.Close() })
	return p
}

var frozenSemantics = []string{"exact-leases", "integer-resources", "start-before", "native-runtime-cap", "method-errors", "per-launch-outcomes", "opaque-cursors", "no-replay"}

func TestLaunchLogCompatOldServer(t *testing.T) {
	// Register the frozen pre-retrieval RPC surface. GetLaunchLog is absent from
	// the service descriptor, rather than a method returning unsupported.
	desc := wire.Provider_ServiceDesc
	desc.Methods = nil
	for _, name := range []string{"Negotiate", "Initialize", "Control", "GetCapabilities", "Submit", "List"} {
		for _, m := range wire.Provider_ServiceDesc.Methods {
			if m.MethodName == name {
				desc.Methods = append(desc.Methods, m)
			}
		}
	}
	if len(desc.Methods) != 6 {
		t.Fatal("legacy descriptor changed")
	}
	ctx, cc := context.WithCancel(context.Background())
	defer cc()
	s := &server{provider: &reverseProvider{}, max: 1 << 20, shutdown: time.Second, lifetime: ctx, cancel: cc, tokens: map[uint64]struct{}{}, opts: ServeOptions{LogOptions: logLimits(t)}}
	p := readPeerHarness(t, s, &desc)
	// Old wire negotiation values remain usable.
	n, e := p.current.rpc.Negotiate(context.Background(), &wire.Negotiation{Protocol: 3, Required: frozenSemantics, MaxMessageBytes: 1 << 20, ShutdownNanos: int64(time.Second)})
	if e != nil || n.MaxMessageBytes != 1<<20 {
		t.Fatal(n, e)
	}
	if _, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, api.ErrLaunchLogUnsupported) {
		t.Fatal(e)
	}
	if _, e := p.GetCapabilities(context.Background()); e != nil {
		t.Fatal(e)
	}
	if _, e := p.List(context.Background(), api.ListRequest{}); e != nil {
		t.Fatal(e)
	}
	if ss, _, e := p.Submit(context.Background(), launches("one"), api.SubmitOptions{}); e != nil || ss[0].Status != api.Accepted {
		t.Fatal(ss, e)
	}
	// Observe uses its old path/fields after the failed optional read.
	stream, cancel := observe(t, p, 2, "two")
	defer cancel()
	if v, e := stream.Recv(); e != nil || v.GetReady() == nil {
		t.Fatal(v, e)
	}
}
func TestLaunchLogCompatOldClient(t *testing.T) {
	p, s, n := logHarness(t, LogOptions{})
	s.negotiated = false
	if Protocol != 3 || handshake.ProtocolVersion != 3 || handshake.MagicCookieKey != "PULSE_PLUGIN_COOKIE" || handshake.MagicCookieValue != "pulse-provider-api-plugin" || ReverseALPN != "pulse-provider-reverse/3" || !reflect.DeepEqual(semantics, frozenSemantics) {
		t.Fatal("baseline changed", ReverseALPN)
	}
	// Frozen old method paths and old request/response fields only.
	var negotiated wire.Negotiated
	if e := p.current.conn.Invoke(context.Background(), "/pulse.provider.plugin.v3.Provider/Negotiate", &wire.Negotiation{Protocol: 3, Required: frozenSemantics, MaxMessageBytes: 1024, ShutdownNanos: int64(time.Second)}, &negotiated); e != nil {
		t.Fatal(e)
	}
	var caps wire.CapabilitiesResponse
	if e := p.current.conn.Invoke(context.Background(), "/pulse.provider.plugin.v3.Provider/GetCapabilities", &wire.Empty{}, &caps); e != nil || !caps.BasesComplete {
		t.Fatal(&caps, e)
	}
	var listing wire.ListResponse
	if e := p.current.conn.Invoke(context.Background(), "/pulse.provider.plugin.v3.Provider/List", &wire.ListRequest{PageSize: 1}, &listing); e != nil {
		t.Fatal(e)
	}
	launch, _ := toLaunch(launches("one")[0])
	var submitted wire.SubmitResponse
	if e := p.current.conn.Invoke(context.Background(), "/pulse.provider.plugin.v3.Provider/Submit", &wire.SubmitRequest{Launches: []*wire.Launch{launch}, Invocation: 1}, &submitted); e != nil || len(submitted.Results) != 1 || n.calls.Load() != 1 {
		t.Fatal(&submitted, e)
	}
	stream, cancel := observe(t, p, 2, "two")
	defer cancel()
	if v, e := stream.Recv(); e != nil || v.GetReady() == nil {
		t.Fatal(v, e)
	}
}
func TestLaunchLogCompatOmittedEstimateAndMalformedPeer(t *testing.T) {
	w, _ := toLaunchLogRead(readPage(), 100)
	w.EstimatedTotalSizeBytes = nil
	peer := &readWirePeer{response: w}
	p := readPeerHarness(t, peer, nil)
	v, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"})
	if e != nil || v.EstimatedTotalSizeBytes != nil || len(v.Records) != 1 {
		t.Fatal(v, e)
	}
	// Controlled malformed peer for client validation, independent of our server.
	peer.response.EstimatedTotalSizeBytes = int64ptr(-1)
	if v, e = p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "one"}); !errors.Is(e, ErrProtocol) || !reflect.DeepEqual(v, api.LaunchLogResponse{}) {
		t.Fatal(v, e)
	}
}
