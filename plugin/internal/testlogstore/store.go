// Package testlogstore models retained provider storage for SDK tests only.
package testlogstore

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"os"
	"sync"
	"time"

	api "github.com/colony-2/pulse-provider-api"
)

type Log struct {
	Records    []api.LaunchLogRecord
	Next       uint64
	First      uint64
	Finalized  bool
	Incomplete bool
	Completed  *time.Time
	Bytes      big.Int
	Estimate   *big.Int
	Unknown    bool
}
type Store struct {
	mu       sync.Mutex
	Scope    string
	Identity string
	Logs     map[string]*Log
	Now      func() time.Time `json:"-"`
}

func New(scope string, now func() time.Time) *Store {
	var nonce [16]byte
	if _, e := rand.Read(nonce[:]); e != nil {
		panic(e)
	}
	return &Store{Scope: scope, Identity: base64.RawURLEncoding.EncodeToString(nonce[:]), Logs: map[string]*Log{}, Now: now}
}
func (s *Store) Create(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Logs[id] = &Log{Next: 1, First: 1}
}
func (s *Store) Append(id string, source api.LogSource, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.Logs[id]
	if l.Finalized {
		return
	}
	for len(data) > 0 {
		n := min(len(data), api.MaxLogRecordBytes)
		l.Records = append(l.Records, api.LaunchLogRecord{Sequence: l.Next, Timestamp: s.Now(), Source: source, Data: append([]byte(nil), data[:n]...)})
		l.Next++
		l.Bytes.Add(&l.Bytes, big.NewInt(int64(n)))
		data = data[n:]
	}
}
func (s *Store) Finalize(id string, incomplete bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.Logs[id]
	l.Finalized = true
	l.Incomplete = l.Incomplete || incomplete
}

// Completion is a workload event, independent of capture finalization.
func (s *Store) Complete(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.Now()
	s.Logs[id].Completed = &t
}
func (s *Store) Trim(id string, before uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.Logs[id]
	n := 0
	for n < len(l.Records) && l.Records[n].Sequence < before {
		l.Bytes.Sub(&l.Bytes, big.NewInt(int64(len(l.Records[n].Data))))
		n++
	}
	l.Records = append([]api.LaunchLogRecord(nil), l.Records[n:]...)
	l.First = min(before, l.Next)
	l.Incomplete = true
}
func (s *Store) SetEstimate(id string, n *big.Int, unknown bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.Logs[id]
	l.Estimate = nil
	if n != nil {
		l.Estimate = new(big.Int).Set(n)
	}
	l.Unknown = unknown
}

// Prune is an explicit configured deletion event; reads never delete history.
func (s *Store) Prune(retention time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, l := range s.Logs {
		if l.Completed != nil && s.Now().Sub(*l.Completed) > retention {
			delete(s.Logs, id)
		}
	}
}

type cursor struct {
	Scope, Identity, Launch string
	Next                    uint64
}

func (s *Store) token(id string, next uint64) string {
	b, _ := json.Marshal(cursor{s.Scope, s.Identity, id, next})
	return base64.RawURLEncoding.EncodeToString(b)
}
func (s *Store) Read(ctx context.Context, q api.LaunchLogRequest) (api.LaunchLogResponse, error) {
	if e := ctx.Err(); e != nil {
		return api.LaunchLogResponse{}, e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.Logs[q.LaunchID]
	if l == nil {
		return api.LaunchLogResponse{}, api.ErrLaunchLogNotFound
	}
	next := l.First
	if q.PageToken != "" {
		b, e := base64.RawURLEncoding.DecodeString(q.PageToken)
		var c cursor
		if e != nil || json.Unmarshal(b, &c) != nil || c.Scope != s.Scope || c.Identity != s.Identity || c.Launch != q.LaunchID || c.Next < l.First || c.Next > l.Next {
			return api.LaunchLogResponse{}, api.ErrLaunchLogCursor
		}
		next = c.Next
	}
	size := q.PageSize
	if size == 0 {
		size = 100
	}
	if size < 1 || size > 100 {
		return api.LaunchLogResponse{}, api.ErrLaunchLogInvalidRequest
	}
	r := api.LaunchLogResponse{Records: []api.LaunchLogRecord{}, Finalized: l.Finalized, Incomplete: l.Incomplete}
	for _, v := range l.Records {
		if v.Sequence < next {
			continue
		}
		if len(r.Records) == size {
			r.HasMore = true
			break
		}
		v.Data = append([]byte(nil), v.Data...)
		r.Records = append(r.Records, v)
		next = v.Sequence + 1
	}
	r.NextPageToken = s.token(q.LaunchID, next)
	n := &l.Bytes
	if l.Estimate != nil {
		n = l.Estimate
	}
	if !l.Unknown && n.Sign() >= 0 && n.IsInt64() {
		v := n.Int64()
		r.EstimatedTotalSizeBytes = &v
	}
	return r, nil
}
func (s *Store) Save(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, e := json.Marshal(s)
	if e != nil {
		return e
	}
	return os.WriteFile(path, b, 0600)
}
func Open(path string, now func() time.Time) (*Store, error) {
	b, e := os.ReadFile(path)
	if e != nil {
		return nil, e
	}
	var s Store
	if e = json.Unmarshal(b, &s); e != nil {
		return nil, e
	}
	s.Now = now
	return &s, nil
}
