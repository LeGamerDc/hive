package logger

import (
	"context"
	"testing"

	"go.uber.org/zap"
)

func TestNewNoopLogger_IsSharedSingleton(t *testing.T) {
	a, b := NewNoopLogger(), NewNoopLogger()
	if a != b {
		t.Errorf("NewNoopLogger() should return a shared instance")
	}
}

func TestNoopLogger_AllMethodsAreSilentAndSafe(t *testing.T) {
	log := NewNoopLogger()

	log.Debug("d", zap.Int("n", 1))
	log.Info("i")
	log.Warn("w")
	log.Error("e")
	log.Fatal("f") // 既不 exit 也不 panic

	if err := log.Sync(); err != nil {
		t.Errorf("Sync() = %v, want nil", err)
	}
	if err := log.Rotate(); err != nil {
		t.Errorf("Rotate() = %v, want nil", err)
	}
	if err := log.Close(); err != nil {
		t.Errorf("Close() = %v, want nil", err)
	}
}

func TestNoopLogger_WithReturnsItself(t *testing.T) {
	log := NewNoopLogger()
	if log.With(zap.String("k", "v")) != log {
		t.Errorf("With() on noop logger should return the same instance")
	}
}

func TestNoopLogger_AsGlobal(t *testing.T) {
	withGlobal(t, NewNoopLogger())

	// 全部入口都应静默且不 panic
	Debug("d")
	Info("i")
	Warn("w")
	Error("e")
	Fatal("f")
	CtxInfo(context.Background(), "ctx")

	if err := Close(); err != nil {
		t.Errorf("Close() = %v, want nil", err)
	}
}
