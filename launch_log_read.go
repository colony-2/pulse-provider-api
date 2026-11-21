package provider

import (
	"context"
	"errors"
	"time"
)

// ProviderWithLaunchLogs optionally reads retained output independently of Submit
// listeners. The method is shaped for eventual promotion to Provider. Reads never
// submit, cancel, retry, or reconcile work, and do not establish workload status.
// Providers should capture during preparation/execution and normally retain logs
// for at least 72 hours after completion, even after native compute is removed.
// Backend configuration may allow longer retention or documented exceptional loss.
// Capture and retention should survive provider restarts without a live listener.
type ProviderWithLaunchLogs interface {
	Provider
	GetLaunchLog(context.Context, LaunchLogRequest) (LaunchLogResponse, error)
}

// LaunchLogRequest reads from the earliest retained record when PageToken is empty.
// LaunchID must match [A-Za-z0-9._-]{1,128}. PageSize is 1–100; zero means 100.
// PageToken is opaque, at most 16384 bytes, bound to provider scope and launch,
// and never a credential. Changing page size preserves its position. Tokens
// should remain usable while their data is retained, including across restarts.
type LaunchLogRequest struct {
	LaunchID  string
	PageSize  int
	PageToken string
}

// LaunchLogResponse owns its records, data slices, and optional estimate. On any
// error discard the entire response. Empty successful Records is nonnil.
// Every success returns a nonempty NextPageToken, including empty pages. Retrying
// a checkpoint starts at the same position and never consumes data. HasMore means
// unread records exist now; an empty page must not set it. When caught up but not
// finalized, poll the checkpoint with a bounded delay to retrieve later output.
type LaunchLogResponse struct {
	Records       []LaunchLogRecord
	NextPageToken string
	HasMore       bool
	// Finalized irreversibly means capture will append nothing further, even if
	// work continues. Finalized logs can still have unread backlog.
	Finalized bool
	// Incomplete discloses known capture gaps or retention trimming across the
	// whole log. A checkpoint into removed data fails instead of skipping ahead.
	Incomplete bool
	// EstimatedTotalSizeBytes estimates currently retained Data bytes across ALL
	// sources and pages, including earlier pages, excluding metadata, encoding,
	// compression and storage overhead. Nil means unknown; present zero means an
	// estimated empty log. Nonnegative estimates may lag, over/understate a page,
	// decrease, or become unknown, even after finalization. Prefer cheap metadata;
	// unavailable, independently failed or overflowing estimates should be nil.
	// Never use this hint to stop paging, infer completion, allocate an exact
	// buffer, or display an exact percentage. No snapshot or exactness is promised.
	EstimatedTotalSizeBytes *int64
}

// LaunchLogRecord preserves raw bytes (at most MaxLogRecordBytes), capture time,
// and existing source meaning. Sequences start at one in stable append order
// across sources; gaps must be disclosed by Incomplete. Records are immutable
// once returned. Timestamps can coincide or arrive out of order and never define
// pagination. Stored sequences/fragmentation are independent of live listeners.
type LaunchLogRecord struct {
	Sequence  uint64
	Timestamp time.Time
	Source    LogSource
	Data      []byte
}

// Retrieval errors are recognizable with errors.Is, including when wrapped.
// Unknown or wholly deleted logs return NotFound before checking cursor validity.
// Invalid, mismatched or expired cursors fail explicitly, never silently reset.
// Backend outages remain errors; cancellation preserves the context category.
var (
	ErrLaunchLogUnsupported    = errors.New("provider: launch log retrieval unsupported")
	ErrLaunchLogNotFound       = errors.New("provider: launch log not found")
	ErrLaunchLogCursor         = errors.New("provider: invalid launch log cursor")
	ErrLaunchLogInvalidRequest = errors.New("provider: invalid launch log request")
)
