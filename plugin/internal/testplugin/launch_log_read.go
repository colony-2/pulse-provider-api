package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/testlogstore"
)

type retainedFixture struct {
	*fixture
	store    *testlogstore.Store
	lifetime context.Context
	mu       sync.Mutex
}

func (f *retainedFixture) Submit(_ context.Context, ls []api.Launch, options api.SubmitOptions) ([]api.Submission, api.LogSubscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	logs := newFixtureLogs(ls, options.Listener, false)
	out := make([]api.Submission, len(ls))
	for i, l := range ls {
		if e := os.WriteFile(filepath.Join(f.dir, "native-"+l.LaunchID), []byte("active"), 0600); e != nil {
			if logs != nil {
				return nil, logs, e
			}
			return nil, nil, e
		}
		f.store.Create(l.LaunchID)
		f.store.Append(l.LaunchID, api.LogSourceLaunch, []byte("preparing"))
		logs.emit(l.LaunchID, api.LogSourceLaunch, []byte("preparing"))
		go f.capture(l.LaunchID, logs)
		out[i] = api.Submission{LaunchID: l.LaunchID, Status: api.Accepted}
	}
	if logs != nil {
		return out, logs, nil
	}
	return out, nil, nil
}

// File gates inject capture/completion events independently of all reads and
// listener state. Native resource files can be removed without deleting history.
func (f *retainedFixture) capture(id string, logs *fixtureLogs) {
	waitFile(f.lifetime, filepath.Join(f.dir, "log-output"))
	if f.lifetime.Err() != nil {
		return
	}
	for _, source := range []api.LogSource{api.LogSourceStdout, api.LogSourceStderr, api.LogSourceCombined} {
		data := []byte{0, 255, 0xe2, 0x82, 0xac}
		f.store.Append(id, source, data)
		logs.emit(id, source, data)
	}
	_ = os.WriteFile(filepath.Join(f.dir, "retained-output-"+id), nil, 0600)
	waitFile(f.lifetime, filepath.Join(f.dir, "log-finalize"))
	if f.lifetime.Err() != nil {
		return
	}
	f.store.Finalize(id, false)
	f.store.Complete(id)
	if logs != nil {
		logs.finish(api.ListenerSourcesClosed, nil)
	}
	_ = os.WriteFile(filepath.Join(f.dir, "retained-finalized-"+id), nil, 0600)
}
func (f *retainedFixture) GetLaunchLog(ctx context.Context, q api.LaunchLogRequest) (api.LaunchLogResponse, error) {
	if q.LaunchID == "backend" {
		return api.LaunchLogResponse{}, errors.New("")
	}
	return f.store.Read(ctx, q)
}
func newRetainedFixture(f *fixture, lifetime context.Context) api.Provider {
	return &retainedFixture{fixture: f, store: testlogstore.New("fixture", time.Now), lifetime: lifetime}
}
