package keyjob

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type lifecycleSigned int64
type lifecycleUnsigned uintptr
type lifecycleString string

func checkKeyBoundaryExecution[K Key](t *testing.T, keys []K) {
	t.Helper()
	const rounds = 8
	type state struct {
		active atomic.Int32
		calls  atomic.Int32
	}
	states := make(map[K]*state, len(keys))
	for _, key := range keys {
		states[key] = new(state)
	}
	p := New[K](WithMaxWorkers(4), WithQueueSize(int32(len(keys)*rounds))) //nolint:gosec // 测试 fixture 最多 4 个 key、每 key 8 个任务。
	release := make(chan struct{})
	for round := range rounds {
		for _, key := range keys {
			s := states[key]
			if err := p.Dispatch(key, func() {
				if s.active.Add(1) != 1 {
					t.Error("same-key tasks overlapped")
				}
				defer s.active.Add(-1)
				<-release
				runtime.Gosched()
				if got := s.calls.Add(1); got != int32(round+1) {
					t.Errorf("FIFO order = %d, want %d", got, round+1)
				}
			}); err != nil {
				close(release)
				_ = p.WaitClose(5 * time.Second)
				t.Fatal(err)
			}
		}
	}
	close(release)
	if err := p.WaitClose(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	for key, s := range states {
		if s.calls.Load() != rounds || s.active.Load() != 0 {
			t.Errorf("key %v lost or retained tasks", key)
		}
	}
	if p.TaskCount() != 0 || p.WorkerCount() != 0 {
		t.Fatal("completed pool retained task accounting")
	}
}

func TestKeyJobIntegerStringAndNamedKeys(t *testing.T) {
	t.Run("int", func(t *testing.T) { checkKeyBoundaryExecution(t, []int{math.MinInt, -1, 0, math.MaxInt}) })
	t.Run("int8", func(t *testing.T) { checkKeyBoundaryExecution(t, []int8{math.MinInt8, -1, 0, math.MaxInt8}) })
	t.Run("int16", func(t *testing.T) { checkKeyBoundaryExecution(t, []int16{math.MinInt16, -1, 0, math.MaxInt16}) })
	t.Run("int32", func(t *testing.T) { checkKeyBoundaryExecution(t, []int32{math.MinInt32, -1, 0, math.MaxInt32}) })
	t.Run("int64", func(t *testing.T) { checkKeyBoundaryExecution(t, []int64{math.MinInt64, -1, 0, math.MaxInt64}) })
	t.Run("uint", func(t *testing.T) { checkKeyBoundaryExecution(t, []uint{0, 1, math.MaxUint}) })
	t.Run("uint8", func(t *testing.T) { checkKeyBoundaryExecution(t, []uint8{0, 1, math.MaxUint8}) })
	t.Run("uint16", func(t *testing.T) { checkKeyBoundaryExecution(t, []uint16{0, 1, math.MaxUint16}) })
	t.Run("uint32", func(t *testing.T) { checkKeyBoundaryExecution(t, []uint32{0, 1, math.MaxUint32}) })
	t.Run("uint64", func(t *testing.T) { checkKeyBoundaryExecution(t, []uint64{0, 1, math.MaxUint64}) })
	t.Run("uintptr", func(t *testing.T) { checkKeyBoundaryExecution(t, []uintptr{0, 1, ^uintptr(0)}) })
	t.Run("string", func(t *testing.T) {
		checkKeyBoundaryExecution(t, []string{"", "\x00", "普通键", strings.Repeat("x", 4096)})
	})
	t.Run("named-int", func(t *testing.T) { checkKeyBoundaryExecution(t, []lifecycleSigned{math.MinInt64, 0, math.MaxInt64}) })
	t.Run("named-uint", func(t *testing.T) { checkKeyBoundaryExecution(t, []lifecycleUnsigned{0, 1, ^lifecycleUnsigned(0)}) })
	t.Run("named-string", func(t *testing.T) { checkKeyBoundaryExecution(t, []lifecycleString{"", "named-key", "\x00"}) })
}

func TestKeyJobRejectsUnsupportedKeyTypesAtCompileTime(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate source module")
	}
	root := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", "..", ".."))
	for _, keyType := range []string{"float32", "float64", "any", "struct{ ID int }", "*int", "bool", "[]int", "map[string]int", "[1]int"} {
		t.Run(keyType, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "invalid.go")
			source := fmt.Sprintf("package invalidkey\nimport \"github.com/legamerdc/hive/algo/job/keyjob\"\nvar _ = keyjob.New[%s]\n", keyType)
			if err := os.WriteFile(file, []byte(source), 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, "go", "test", "-run=^$", file)
			cmd.Dir = root
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "does not satisfy") || !strings.Contains(string(out), "keyjob.Key") {
				t.Fatalf("expected actual keyjob.New type-constraint rejection, got err=%v:\n%s", err, out)
			}
		})
	}
}
