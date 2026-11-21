package provider

import "context"

type legacyProvider struct{}

func (legacyProvider) GetCapabilities(context.Context) (Capabilities, error) {
	return Capabilities{}, nil
}
func (legacyProvider) Submit(context.Context, []Launch, SubmitOptions) ([]Submission, LogSubscription, error) {
	return nil, nil, nil
}
func (legacyProvider) List(context.Context, ListRequest) (ListResponse, error) {
	return ListResponse{}, nil
}

type retainedProvider struct{ legacyProvider }

func (retainedProvider) GetLaunchLog(context.Context, LaunchLogRequest) (LaunchLogResponse, error) {
	return LaunchLogResponse{Records: []LaunchLogRecord{}, NextPageToken: "tail"}, nil
}

var _ Provider = legacyProvider{}
var _ Provider = retainedProvider{}
var _ ProviderWithLaunchLogs = retainedProvider{}
