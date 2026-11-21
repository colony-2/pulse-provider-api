package consumer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin"
)

var _ api.ProviderWithLaunchLogs = (*plugin.Process)(nil)
var _ api.ProviderWithLaunchLogs = (*plugin.Connection)(nil)

type oldProvider struct{}

func (oldProvider) GetCapabilities(context.Context) (api.Capabilities, error) {
	return api.Capabilities{}, nil
}
func (oldProvider) List(context.Context, api.ListRequest) (api.ListResponse, error) {
	return api.ListResponse{}, nil
}
func (oldProvider) Submit(context.Context, []api.Launch, api.SubmitOptions) ([]api.Submission, api.LogSubscription, error) {
	return nil, nil, nil
}

var _ api.Provider = oldProvider{}

type newProvider struct{ oldProvider }

func (newProvider) GetLaunchLog(context.Context, api.LaunchLogRequest) (api.LaunchLogResponse, error) {
	return api.LaunchLogResponse{}, nil
}

var _ api.ProviderWithLaunchLogs = newProvider{}

func TestIndependentLaunchLogRead(t *testing.T) {
	dir := t.TempDir()
	p, e := plugin.Start(context.Background(), plugin.StartOptions{Executable: os.Getenv("LOG_FIXTURE"), Env: map[string]string{"MODE": "retained", "EVENT_DIR": dir}, Init: plugin.Initialization{Name: "fixture", BaseDir: dir, ConfigYAML: []byte("mode: fixture\n"), ExecutorEnv: map[string]string{"EXECUTOR_ONLY": "executor-default"}}})
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	ls := []api.Launch{{LaunchID: "independent", Allocation: api.Allocation{Base: "test"}, Job: api.JobRef{JobDB: "db", InstanceID: "instance", TenantID: "tenant", JobID: "job"}, Lease: "private-lease"}}
	if _, _, e = p.Submit(context.Background(), ls, api.SubmitOptions{}); e != nil {
		t.Fatal(e)
	}
	v, e := p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "independent"})
	if e != nil || len(v.Records) != 1 || v.Finalized || v.EstimatedTotalSizeBytes == nil || *v.EstimatedTotalSizeBytes != 9 {
		t.Fatal(v, e)
	}
	for _, name := range []string{"log-output", "log-finalize"} {
		if e = os.WriteFile(filepath.Join(dir, name), nil, 0600); e != nil {
			t.Fatal(e)
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, e := os.Stat(filepath.Join(dir, "retained-finalized-independent")); e == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fixture did not finalize")
		}
		time.Sleep(5 * time.Millisecond)
	}
	v, e = p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "independent", PageToken: v.NextPageToken})
	if e != nil || len(v.Records) != 3 || !v.Finalized || *v.EstimatedTotalSizeBytes != 24 {
		t.Fatal(v, e)
	}
	if _, e = p.GetLaunchLog(context.Background(), api.LaunchLogRequest{LaunchID: "missing"}); !errors.Is(e, api.ErrLaunchLogNotFound) {
		t.Fatal(e)
	}
}
