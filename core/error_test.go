package core

import (
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestIsRetryableError(t *testing.T) {
	retryInternal, err := status.New(codes.Internal, "internal").WithDetails(&errdetails.RetryInfo{})
	if err != nil {
		t.Fatalf("WithDetails() error = %v", err)
	}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "plain unavailable", err: status.Error(codes.Unavailable, "network error"), want: false},
		{name: "retry marker on another code", err: retryInternal.Err(), want: false},
		{name: "wrong node", err: ErrWrongNode, want: true},
		{name: "object moved", err: ErrObjectMoved, want: true},
		{name: "wrong flag", err: ErrWrongFlag, want: true},
		{name: "retry", err: ErrRetry, want: true},
		{name: "object busy", err: ErrObjectBusy, want: true},
		{name: "closing", err: ErrClosing, want: true},
		{name: "halting", err: ErrHalting, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsRetryableError(tt.err); got != tt.want {
				t.Errorf("IsRetryableError() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRetryableErrorDetailSurvivesStatusRoundTrip(t *testing.T) {
	err := NewRetryableError("retry me")
	roundTripped := status.FromProto(status.Convert(err).Proto()).Err()

	if !IsRetryableError(roundTripped) {
		t.Fatalf("round-tripped error %v lost retry detail", roundTripped)
	}
	if got := status.Convert(roundTripped).Message(); got != "retry me" {
		t.Fatalf("round-tripped message = %q, want %q", got, "retry me")
	}
}
