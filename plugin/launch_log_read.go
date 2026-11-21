package plugin

import (
	"context"
	"errors"

	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/wire"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ api.ProviderWithLaunchLogs = (*Process)(nil)
var _ api.ProviderWithLaunchLogs = (*Connection)(nil)

func validateLaunchLogRead(q *api.LaunchLogRequest) error {
	if q.PageSize == 0 {
		q.PageSize = 100
	}
	if !validLogID(q.LaunchID) || q.PageSize < 1 || q.PageSize > 100 || len(q.PageToken) > 16384 {
		return api.ErrLaunchLogInvalidRequest
	}
	return nil
}

func (p *sessionCaller) GetLaunchLog(ctx context.Context, q api.LaunchLogRequest) (api.LaunchLogResponse, error) {
	if e := validateLaunchLogRead(&q); e != nil {
		return api.LaunchLogResponse{}, e
	}
	g, c, release, e := p.acquire(ctx)
	if e != nil {
		return api.LaunchLogResponse{}, e
	}
	defer release()
	req := &wire.LaunchLogReadRequest{LaunchId: []byte(q.LaunchID), PageSize: int32(q.PageSize), PageToken: []byte(q.PageToken)}
	if e = p.beforeDispatch(c, g, req); e != nil {
		return api.LaunchLogResponse{}, e
	}
	// Keep the negotiated envelope enforced by gRPC before decoding payloads.
	// The status adapter distinguishes structured remote saturation from local
	// send/receive size failures without inspecting human-readable text.
	r, e := g.rpc.GetLaunchLog(c, req, callOptions(g)...)
	if e != nil {
		return api.LaunchLogResponse{}, launchLogCallError(c, g, e)
	}
	if proto.Size(r) > g.limit {
		return api.LaunchLogResponse{}, ErrTooLarge
	}
	return fromLaunchLogRead(r, q.PageSize)
}

func (s *server) GetLaunchLog(ctx context.Context, r *wire.LaunchLogReadRequest) (*wire.LaunchLogReadResponse, error) {
	if r == nil {
		return &wire.LaunchLogReadResponse{Error: launchLogReadError(api.ErrLaunchLogInvalidRequest)}, nil
	}
	q := api.LaunchLogRequest{LaunchID: string(r.LaunchId), PageSize: int(r.PageSize), PageToken: string(r.PageToken)}
	if e := validateLaunchLogRead(&q); e != nil {
		return &wire.LaunchLogReadResponse{Error: launchLogReadError(e)}, nil
	}
	p, ok := s.provider.(api.ProviderWithLaunchLogs)
	if !ok {
		return &wire.LaunchLogReadResponse{Error: launchLogReadError(api.ErrLaunchLogUnsupported)}, nil
	}
	// Disable transparent retry once native dispatch is possible.
	if e := grpc.SendHeader(ctx, metadata.MD{}); e != nil {
		return nil, e
	}
	v, e := p.GetLaunchLog(ctx, q)
	if e != nil {
		return &wire.LaunchLogReadResponse{Error: launchLogReadError(e)}, nil
	}
	out, e := toLaunchLogRead(v, q.PageSize)
	if e != nil {
		return &wire.LaunchLogReadResponse{Error: launchLogReadError(e)}, nil
	}
	return out, nil
}

func validateLaunchLogPage(v api.LaunchLogResponse, size int) error {
	if len(v.NextPageToken) == 0 || len(v.NextPageToken) > 16384 || len(v.Records) > size || (len(v.Records) == 0 && v.HasMore) || (v.EstimatedTotalSizeBytes != nil && *v.EstimatedTotalSizeBytes < 0) {
		return ErrProtocol
	}
	var seq uint64
	for _, r := range v.Records {
		if r.Sequence <= seq || !validLogTime(r.Timestamp) || r.Source.Prefix() == "" || len(r.Data) > api.MaxLogRecordBytes {
			return ErrProtocol
		}
		seq = r.Sequence
	}
	return nil
}
func copyEstimate(v *int64) *int64 {
	if v == nil {
		return nil
	}
	n := *v
	return &n
}
func toLaunchLogRead(v api.LaunchLogResponse, size int) (*wire.LaunchLogReadResponse, error) {
	if e := validateLaunchLogPage(v, size); e != nil {
		return nil, e
	}
	r := &wire.LaunchLogReadResponse{NextPageToken: []byte(v.NextPageToken), HasMore: v.HasMore, Finalized: v.Finalized, Incomplete: v.Incomplete, EstimatedTotalSizeBytes: copyEstimate(v.EstimatedTotalSizeBytes)}
	for _, v := range v.Records {
		r.Records = append(r.Records, &wire.LaunchLogReadRecord{Sequence: v.Sequence, Timestamp: timestamppb.New(v.Timestamp), Source: string(v.Source), Data: append([]byte(nil), v.Data...)})
	}
	return r, nil
}
func fromLaunchLogRead(r *wire.LaunchLogReadResponse, size int) (api.LaunchLogResponse, error) {
	if r == nil {
		return api.LaunchLogResponse{}, ErrProtocol
	}
	if e := fromLaunchLogReadError(r.Error); e != nil {
		return api.LaunchLogResponse{}, e
	}
	v := api.LaunchLogResponse{Records: make([]api.LaunchLogRecord, 0, len(r.Records)), NextPageToken: string(r.NextPageToken), HasMore: r.HasMore, Finalized: r.Finalized, Incomplete: r.Incomplete, EstimatedTotalSizeBytes: copyEstimate(r.EstimatedTotalSizeBytes)}
	for _, r := range r.Records {
		if r == nil || r.Timestamp == nil || r.Timestamp.CheckValid() != nil {
			return api.LaunchLogResponse{}, ErrProtocol
		}
		v.Records = append(v.Records, api.LaunchLogRecord{Sequence: r.Sequence, Timestamp: r.Timestamp.AsTime(), Source: api.LogSource(r.Source), Data: append([]byte(nil), r.Data...)})
	}
	if e := validateLaunchLogPage(v, size); e != nil {
		return api.LaunchLogResponse{}, e
	}
	return v, nil
}

var launchLogErrorClasses = []struct {
	class string
	err   error
}{
	{"canceled", context.Canceled}, {"deadline", context.DeadlineExceeded},
	{"launch_log_unsupported", api.ErrLaunchLogUnsupported}, {"launch_log_not_found", api.ErrLaunchLogNotFound},
	{"launch_log_cursor", api.ErrLaunchLogCursor}, {"launch_log_invalid_request", api.ErrLaunchLogInvalidRequest}, {"launch_log_protocol", ErrProtocol},
}

func launchLogReadError(e error) *wire.MethodError {
	if e == nil {
		return nil
	}
	r := &wire.MethodError{Class: "method", Text: []byte(e.Error())}
	for _, v := range launchLogErrorClasses {
		if errors.Is(e, v.err) {
			r.Class = v.class
			break
		}
	}
	return r
}

type launchLogMethodError struct {
	text     string
	category error
}

func (e *launchLogMethodError) Error() string { return e.text }
func (e *launchLogMethodError) Unwrap() error { return e.category }
func fromLaunchLogReadError(e *wire.MethodError) error {
	if e == nil {
		return nil
	}
	for _, v := range launchLogErrorClasses {
		if e.Class == v.class {
			return &launchLogMethodError{string(e.Text), v.err}
		}
	}
	if e.Class == "" || e.Class == "method" {
		return errors.New(string(e.Text))
	}
	return ErrProtocol
}

// These details distinguish envelope limits from busy servers without relying
// on status text. They are attached only to the additive retrieval operation.
func launchLogStatus(code codes.Code, reason string) error {
	s := status.New(code, reason)
	detailed, e := s.WithDetails(&errdetails.ErrorInfo{Domain: "pulse.provider.launch_log", Reason: reason})
	if e != nil {
		return s.Err()
	}
	return detailed.Err()
}
func launchLogCallError(ctx context.Context, g *generation, e error) error {
	// A lost generation can cancel the per-call context; it is still transport
	// loss, while user cancellation retains its context classification.
	if g.ctx.Err() != nil {
		return ErrTransport
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	s := status.Convert(e)
	for _, d := range s.Details() {
		if d, ok := d.(*errdetails.ErrorInfo); ok && d.Domain == "pulse.provider.launch_log" {
			switch d.Reason {
			case "message bound":
				return ErrTooLarge
			case "concurrency bound":
				return ErrSaturated
			case "not ready":
				return ErrUnavailable
			}
		}
	}
	switch s.Code() {
	case codes.Unimplemented:
		return api.ErrLaunchLogUnsupported
	case codes.Unavailable:
		return ErrTransport
	case codes.Canceled:
		return safeError(ErrTransport, context.Canceled)
	case codes.DeadlineExceeded:
		return safeError(ErrTransport, context.DeadlineExceeded)
	case codes.ResourceExhausted:
		return ErrTooLarge // gRPC send/receive envelope violation
	}
	return ErrTransport
}
