package core

import (
	"testing"
)

func TestCloseReasonString(t *testing.T) {
	tests := []struct {
		reason   CloseReason
		expected string
	}{
		{Migrating, "migrating"},
		{IdleKick, "idle_kick"},
		{ForceKill, "force_kill"},
		{Shutdown, "shutdown"},
		{Requested, "requested"},
		{CloseReason(100), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			result := tt.reason.String()
			if result != tt.expected {
				t.Errorf("CloseReason(%d).String() = %q, want %q", tt.reason, result, tt.expected)
			}
		})
	}
}

func TestObjectKeyString(t *testing.T) {
	key := ObjectKey{
		Namespace: "game",
		RouteKey:  "user-123",
		ObjectKey: "user-123",
	}

	expected := "game/user-123/user-123"
	result := key.String()
	if result != expected {
		t.Errorf("ObjectKey.String() = %q, want %q", result, expected)
	}
}

func TestObjectKeyWorkerKey(t *testing.T) {
	key := ObjectKey{
		Namespace: "game",
		RouteKey:  "user-123",
		ObjectKey: "user-456",
	}

	expected := "game:user-456"
	result := key.WorkerKey()
	if result != expected {
		t.Errorf("ObjectKey.WorkerKey() = %q, want %q", result, expected)
	}
}
