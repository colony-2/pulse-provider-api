package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"time"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var testKey = []byte("isolated loopback advice fixture")

type observedProto struct{ encoding.CodecV2 }

func (codec observedProto) Marshal(value any) (mem.BufferSlice, error) {
	encoded, err := codec.CodecV2.Marshal(value)
	message, isProto := value.(proto.Message)
	if err == nil && isProto && message.ProtoReflect().Descriptor().FullName() == "pulse.provider.plugin.v3.SubmitRequest" {
		launch := bytesField(encoded.Materialize(), 2)
		fmt.Fprintf(os.Stderr, "submit field7=%t\n", len(bytesField(launch, 7)) > 0)
	}
	return encoded, err
}

func bytesField(encoded []byte, number protowire.Number) []byte {
	for len(encoded) > 0 {
		field, kind, tagLen := protowire.ConsumeTag(encoded)
		if tagLen < 0 {
			return nil
		}
		encoded = encoded[tagLen:]
		if field == number && kind == protowire.BytesType {
			data, _ := protowire.ConsumeBytes(encoded)
			return data
		}
		fieldLen := protowire.ConsumeFieldValue(field, kind, encoded)
		if fieldLen < 0 {
			return nil
		}
		encoded = encoded[fieldLen:]
	}
	return nil
}

func init() {
	encoding.RegisterCodecV2(observedProto{encoding.GetCodecV2("proto")})
}

type native struct{ events string }

func (native) GetCapabilities(context.Context) (api.Capabilities, error) {
	return api.Capabilities{BasesComplete: true, Bases: []api.BaseCapabilities{{Name: "base"}}}, nil
}

func (native) List(context.Context, api.ListRequest) (api.ListResponse, error) {
	return api.ListResponse{}, nil
}

func (provider native) Submit(_ context.Context, launches []api.Launch, _ api.SubmitOptions) ([]api.Submission, api.LogSubscription, error) {
	log, err := os.OpenFile(provider.events, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return nil, nil, err
	}
	defer log.Close()
	if len(launches) != 1 || launches[0].LaunchID != "mixed" || launches[0].Base != "base" || launches[0].Lease != "exact-lease" {
		return nil, nil, fmt.Errorf("unexpected launch")
	}
	if _, err := fmt.Fprintln(log, "native advice="+received(launches[0])); err != nil {
		return nil, nil, err
	}
	return []api.Submission{{LaunchID: "mixed", Status: api.Accepted}}, nil, nil
}

func run(ctx context.Context) error {
	mode, target, base, events := os.Args[1], os.Args[2], os.Args[3], os.Args[4]
	init := plugin.Initialization{Name: "mixed", BaseDir: base}
	factory := func(context.Context, plugin.Init) (api.Provider, plugin.Cleanup, error) {
		return native{events: events}, nil, nil
	}
	var provider api.Provider
	switch mode {
	case "serve":
		return plugin.Serve(factory, plugin.ServeOptions{})
	case "run":
		return plugin.Run(ctx, factory, plugin.RunOptions{AuthMode: plugin.ReverseAuthMutualKey, Transport: plugin.ReverseTransportHTTP, MutualKey: testKey, Address: target, Init: init})
	case "process":
		process, err := plugin.Start(ctx, plugin.StartOptions{Executable: target, Args: []string{"serve", "-", base, events}, Init: init})
		if err != nil {
			return err
		}
		defer process.Close()
		provider = process
	case "reverse":
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		defer listener.Close()
		collector, err := plugin.StartCollector(ctx, listener, plugin.CollectorOptions{AuthMode: plugin.ReverseAuthMutualKey, Transport: plugin.ReverseTransportHTTP, MutualKeys: map[string][]byte{"mixed": testKey}})
		if err != nil {
			return err
		}
		defer collector.Close()
		child := exec.CommandContext(ctx, target, "run", listener.Addr().String(), base, events)
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			return err
		}
		defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
		snapshot, err := collector.WaitForChange(ctx, 0)
		for err == nil && len(snapshot.Providers) == 0 {
			snapshot, err = collector.WaitForChange(ctx, snapshot.Revision)
		}
		if err != nil {
			return err
		}
		provider = snapshot.Providers[0].Provider
	default:
		return fmt.Errorf("invalid mode %q", mode)
	}
	launch := api.Launch{LaunchID: "mixed", Allocation: api.Allocation{Base: "base", CPUMillis: 100}, Job: api.JobRef{JobDB: "db", InstanceID: "instance", TenantID: "tenant", JobID: "job"}, Lease: "exact-lease"}
	addAdvice(&launch)
	results, _, err := provider.Submit(ctx, []api.Launch{launch}, api.SubmitOptions{})
	if err != nil || len(results) != 1 || results[0].LaunchID != "mixed" || results[0].Status != api.Accepted {
		return fmt.Errorf("mixed Submit: %v, %v", results, err)
	}
	fmt.Println("accepted mixed")
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
