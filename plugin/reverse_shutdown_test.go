package plugin

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCollectorShutdownAlreadyDisconnected(t *testing.T) {
	for _, mode := range reverseModes {
		t.Run(mode, func(t *testing.T) {
			collector, peer, providerSocket, _ := shutdownPeer(t, mode, time.Second, nil, false)
			if err := providerSocket.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-peer.socket.done:
			case <-time.After(3 * time.Second):
				t.Fatal("collector transport did not observe provider disconnect")
			}
			snapshot, err := collector.Snapshot()
			if err != nil || len(snapshot.Providers) != 1 || snapshot.Providers[0].Provider != peer {
				t.Fatalf("disconnected generation must still be registered: %+v, %v", snapshot, err)
			}
			if err := collector.Close(); err != nil {
				t.Fatalf("Close with a registered but disconnected generation: %v", err)
			}
		})
	}
}

func TestCollectorShutdownCleanupCallbackError(t *testing.T) {
	for _, mode := range reverseModes {
		t.Run(mode, func(t *testing.T) {
			callbackCtxErr := make(chan error, 1)
			collector, _, _, rpcResult := shutdownPeer(t, mode, time.Second, func(ctx context.Context) error {
				callbackCtxErr <- ctx.Err()
				return errors.New("cleanup callback failed")
			}, false)
			if err := collector.Close(); !errors.Is(err, ErrCleanup) {
				t.Fatalf("Close after callback failure: got %v, want ErrCleanup", err)
			}
			select {
			case err := <-callbackCtxErr:
				if err != nil {
					t.Fatalf("cleanup context expired before callback returned its error: %v", err)
				}
			default:
				t.Fatal("shutdown did not reach cleanup callback")
			}
			if err := shutdownRPCResult(t, rpcResult); status.Code(err) != codes.DeadlineExceeded || status.Convert(err).Message() != "cleanup" {
				t.Fatalf("expected provider cleanup response, got %v", err)
			}
		})
	}
}

func TestCollectorShutdownCleanupTimeoutTransportLoss(t *testing.T) {
	for _, mode := range reverseModes {
		t.Run(mode, func(t *testing.T) {
			cleanupExpired := make(chan error, 1)
			release := make(chan struct{})
			defer close(release)
			collector, _, _, rpcResult := shutdownPeer(t, mode, 80*time.Millisecond, func(ctx context.Context) error {
				<-ctx.Done()
				cleanupExpired <- ctx.Err()
				<-release
				return nil
			}, true)
			start := time.Now()
			result := make(chan error, 1)
			go func() { result <- collector.Close() }()
			select {
			case err := <-result:
				if !errors.Is(err, ErrCleanup) {
					t.Fatalf("Close after in-flight cleanup timeout: got %v, want ErrCleanup", err)
				}
			case <-time.After(collector.opts.ShutdownTimeout + 250*time.Millisecond):
				t.Fatalf("collector did not close within its shutdown bound: %v", time.Since(start))
			}
			if err := shutdownRPCResult(t, rpcResult); status.Code(err) != codes.Unavailable && !errors.Is(err, io.EOF) {
				t.Fatalf("shutdown RPC did not lose its transport: %v", err)
			}
			select {
			case err := <-cleanupExpired:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("shutdown did not reach cleanup callback or cleanup did not exceed its budget")
			}
		})
	}
}

func shutdownRPCResult(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	default:
		t.Fatal("shutdown RPC did not complete before collector returned")
		return nil
	}
}

type shutdownClient struct {
	wire.ProviderClient
	result chan error
}

func (client shutdownClient) Control(ctx context.Context, request *wire.ControlRequest, opts ...grpc.CallOption) (*wire.Empty, error) {
	response, err := client.ProviderClient.Control(ctx, request, opts...)
	if request.Shutdown {
		client.result <- err
	}
	return response, err
}

// shutdownPeer runs normal admission and the SDK's provider handler on a real
// TCP connection. It does not start the membership monitor, so the disconnect
// test can hold the stale-registration window open without a scheduling race.
func shutdownPeer(t *testing.T, mode string, cleanupTimeout time.Duration, cleanup Cleanup, dropCleanupResponse bool) (*Collector, *Connection, net.Conn, <-chan error) {
	t.Helper()
	trust := modeTrust(t, mode)
	options := collectorOptions(trust)
	options.ShutdownTimeout = time.Second
	collector := testCollector(t, options)
	run := runOptions(t, collector, trust, "alpha")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	providerSocket, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = providerSocket.Close() })
	raw, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	socket := newSessionSocket(raw)
	collector.mu.Lock()
	collector.sockets[socket] = struct{}{}
	collector.mu.Unlock()
	collector.pending <- struct{}{}
	admitted := make(chan struct{})
	go func() {
		collector.admit(socket)
		close(admitted)
	}()

	var transport net.Conn = providerSocket
	if run.Transport != ReverseTransportHTTP {
		transport = tls.Client(providerSocket, run.TLSConfig)
	}
	_ = transport.SetDeadline(time.Now().Add(time.Second))
	if run.AuthMode == ReverseAuthMutualKey {
		if err := writeKeyRequest(transport, run.Init.Name, run.MutualKey); err != nil {
			t.Fatal(err)
		}
	}
	if id, err := readAdmission(transport); err != nil || id != run.Init.Name {
		t.Fatalf("reverse admission: %q, %v", id, err)
	}
	_ = transport.SetDeadline(time.Time{})
	lifetime, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	provider := &server{
		opts: run.Serve, lifetime: lifetime, cancel: cancel, reverseInit: &run.Init,
		max: DefaultMessageBytes, shutdown: cleanupTimeout, factoryDone: make(chan struct{}),
		factory: func(context.Context, Init) (api.Provider, Cleanup, error) { return &reverseProvider{}, cleanup, nil },
	}
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if control, ok := req.(*wire.ControlRequest); ok && control.Shutdown && dropCleanupResponse && status.Code(err) == codes.DeadlineExceeded {
			_ = providerSocket.Close()
		}
		return resp, err
	}))
	t.Cleanup(grpcServer.Stop)
	wire.RegisterProviderServer(grpcServer, provider)
	go func() { _ = grpcServer.Serve(newSocketListener(newSessionSocket(transport))) }()
	peer := nextSnapshot(t, collector, 1).Providers[0].Provider.(*Connection)
	<-admitted
	result := make(chan error, 1)
	peer.g.rpc = shutdownClient{ProviderClient: peer.g.rpc, result: result}
	return collector, peer, providerSocket, result
}
