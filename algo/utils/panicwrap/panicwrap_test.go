package panicwrap

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ============================================================================
// Do 测试
// ============================================================================

func TestDo_NormalExecution(t *testing.T) {
	executed := false
	err := Do(func() {
		executed = true
	})
	if err != nil {
		t.Errorf("Do() = %v, want nil", err)
	}
	if !executed {
		t.Error("function was not executed")
	}
}

func TestDo_Panic(t *testing.T) {
	err := Do(func() {
		panic("test panic")
	})
	if err == nil {
		t.Error("Do() = nil, want error")
	}
	if !strings.Contains(err.Error(), "panic: test panic") {
		t.Errorf("Do() = %v, want error containing 'panic: test panic'", err)
	}
}

func TestDo_PanicWithError(t *testing.T) {
	err := Do(func() {
		panic(errors.New("error panic"))
	})
	if err == nil {
		t.Error("Do() = nil, want error")
	}
	if !strings.Contains(err.Error(), "error panic") {
		t.Errorf("Do() = %v, want error containing 'error panic'", err)
	}
}

func TestDo_PanicWithInt(t *testing.T) {
	err := Do(func() {
		panic(42)
	})
	if err == nil {
		t.Error("Do() = nil, want error")
	}
	if !strings.Contains(err.Error(), "42") {
		t.Errorf("Do() = %v, want error containing '42'", err)
	}
}

// ============================================================================
// Do1 测试
// ============================================================================

func TestDo1_NormalExecution(t *testing.T) {
	var result int
	err := Do1(func(x int) {
		result = x * 2
	}, 5)
	if err != nil {
		t.Errorf("Do1() = %v, want nil", err)
	}
	if result != 10 {
		t.Errorf("result = %d, want 10", result)
	}
}

func TestDo1_Panic(t *testing.T) {
	err := Do1(func(x int) {
		panic("test panic")
	}, 5)
	if err == nil {
		t.Error("Do1() = nil, want error")
	}
}

func TestDo1_StringType(t *testing.T) {
	var result string
	err := Do1(func(s string) {
		result = s + " world"
	}, "hello")
	if err != nil {
		t.Errorf("Do1() = %v, want nil", err)
	}
	if result != "hello world" {
		t.Errorf("result = %q, want %q", result, "hello world")
	}
}

func TestDo1_StructType(t *testing.T) {
	type item struct {
		value int
	}
	var result int
	err := Do1(func(i item) {
		result = i.value
	}, item{value: 42})
	if err != nil {
		t.Errorf("Do1() = %v, want nil", err)
	}
	if result != 42 {
		t.Errorf("result = %d, want 42", result)
	}
}

// ============================================================================
// Do2 测试
// ============================================================================

func TestDo2_NormalExecution(t *testing.T) {
	var result int
	err := Do2(func(x, y int) {
		result = x + y
	}, 3, 7)
	if err != nil {
		t.Errorf("Do2() = %v, want nil", err)
	}
	if result != 10 {
		t.Errorf("result = %d, want 10", result)
	}
}

func TestDo2_Panic(t *testing.T) {
	err := Do2(func(x, y int) {
		panic("test panic")
	}, 3, 7)
	if err == nil {
		t.Error("Do2() = nil, want error")
	}
}

func TestDo2_MixedTypes(t *testing.T) {
	var result string
	err := Do2(func(s string, n int) {
		result = s + string(rune('0'+n)) //nolint:gosec // 测试用小整数，无溢出风险
	}, "value:", 5)
	if err != nil {
		t.Errorf("Do2() = %v, want nil", err)
	}
	if result != "value:5" {
		t.Errorf("result = %q, want %q", result, "value:5")
	}
}

// ============================================================================
// Do3 测试
// ============================================================================

func TestDo3_NormalExecution(t *testing.T) {
	var result int
	err := Do3(func(x, y, z int) {
		result = x + y + z
	}, 1, 2, 3)
	if err != nil {
		t.Errorf("Do3() = %v, want nil", err)
	}
	if result != 6 {
		t.Errorf("result = %d, want 6", result)
	}
}

func TestDo3_Panic(t *testing.T) {
	err := Do3(func(x, y, z int) {
		panic("test panic")
	}, 1, 2, 3)
	if err == nil {
		t.Error("Do3() = nil, want error")
	}
}

func TestDo3_MixedTypes(t *testing.T) {
	type config struct {
		multiplier int
	}
	var result int
	err := Do3(func(a int, b int, c config) {
		result = (a + b) * c.multiplier
	}, 2, 3, config{multiplier: 4})
	if err != nil {
		t.Errorf("Do3() = %v, want nil", err)
	}
	if result != 20 {
		t.Errorf("result = %d, want 20", result)
	}
}

// ============================================================================
// DoE1 测试
// ============================================================================

func TestDoE1_NormalExecution_NoError(t *testing.T) {
	err := DoE(func() error {
		return nil
	})
	if err != nil {
		t.Errorf("DoE1() = %v, want nil", err)
	}
}

func TestDoE1_NormalExecution_WithError(t *testing.T) {
	expectedErr := errors.New("expected error")
	err := DoE(func() error {
		return expectedErr
	})
	if !errors.Is(err, expectedErr) {
		t.Errorf("DoE1() = %v, want %v", err, expectedErr)
	}
}

func TestDoE1_Panic(t *testing.T) {
	err := DoE(func() error {
		panic("test panic")
	})
	if err == nil {
		t.Error("DoE1() = nil, want error")
	}
	if !strings.Contains(err.Error(), "panic: test panic") {
		t.Errorf("DoE1() = %v, want error containing 'panic: test panic'", err)
	}
}

// ============================================================================
// Do1E 测试
// ============================================================================

func TestDo1E_NormalExecution_NoError(t *testing.T) {
	var result int
	err := Do1E(func(x int) error {
		result = x * 2
		return nil
	}, 5)
	if err != nil {
		t.Errorf("Do1E() = %v, want nil", err)
	}
	if result != 10 {
		t.Errorf("result = %d, want 10", result)
	}
}

func TestDo1E_NormalExecution_WithError(t *testing.T) {
	expectedErr := errors.New("expected error")
	err := Do1E(func(x int) error {
		return expectedErr
	}, 5)
	if !errors.Is(err, expectedErr) {
		t.Errorf("Do1E() = %v, want %v", err, expectedErr)
	}
}

func TestDo1E_Panic(t *testing.T) {
	err := Do1E(func(x int) error {
		panic("test panic")
	}, 5)
	if err == nil {
		t.Error("Do1E() = nil, want error")
	}
}

func TestDo1E_StringType(t *testing.T) {
	var result string
	err := Do1E(func(s string) error {
		result = s + "!"
		return nil
	}, "hello")
	if err != nil {
		t.Errorf("Do1E() = %v, want nil", err)
	}
	if result != "hello!" {
		t.Errorf("result = %q, want %q", result, "hello!")
	}
}

// ============================================================================
// Retry 测试
// ============================================================================

func TestRetry_SuccessOnFirstAttempt(t *testing.T) {
	var attempts int32
	err := Retry(func() error {
		atomic.AddInt32(&attempts, 1)
		return nil
	}, 3, 10*time.Millisecond)
	if err != nil {
		t.Errorf("Retry() = %v, want nil", err)
	}
	if attempts != 1 {
		t.Errorf("attempts = %d, want 1", attempts)
	}
}

func TestRetry_SuccessOnSecondAttempt(t *testing.T) {
	var attempts int32
	err := Retry(func() error {
		n := atomic.AddInt32(&attempts, 1)
		if n < 2 {
			return errors.New("temporary error")
		}
		return nil
	}, 3, 10*time.Millisecond)
	if err != nil {
		t.Errorf("Retry() = %v, want nil", err)
	}
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2", attempts)
	}
}

func TestRetry_AllAttemptsFail(t *testing.T) {
	var attempts int32
	expectedErr := errors.New("persistent error")
	err := Retry(func() error {
		atomic.AddInt32(&attempts, 1)
		return expectedErr
	}, 3, 10*time.Millisecond)
	if err == nil {
		t.Error("Retry() = nil, want error")
	}
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
}

func TestRetry_PanicRecovery(t *testing.T) {
	var attempts int32
	err := Retry(func() error {
		n := atomic.AddInt32(&attempts, 1)
		if n < 2 {
			panic("temporary panic")
		}
		return nil
	}, 3, 10*time.Millisecond)
	if err != nil {
		t.Errorf("Retry() = %v, want nil", err)
	}
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2", attempts)
	}
}

func TestRetry_AllAttemptsPanic(t *testing.T) {
	var attempts int32
	err := Retry(func() error {
		atomic.AddInt32(&attempts, 1)
		panic("persistent panic")
	}, 3, 10*time.Millisecond)
	if err == nil {
		t.Error("Retry() = nil, want error")
	}
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
	if !strings.Contains(err.Error(), "panic") {
		t.Errorf("Retry() = %v, want error containing 'panic'", err)
	}
}

func TestRetry_SingleAttempt(t *testing.T) {
	var attempts int32
	err := Retry(func() error {
		atomic.AddInt32(&attempts, 1)
		return errors.New("error")
	}, 1, 10*time.Millisecond)
	if err == nil {
		t.Error("Retry() = nil, want error")
	}
	if attempts != 1 {
		t.Errorf("attempts = %d, want 1", attempts)
	}
}

func TestRetry_ZeroDelay(t *testing.T) {
	var attempts int32
	start := time.Now()
	err := Retry(func() error {
		n := atomic.AddInt32(&attempts, 1)
		if n < 3 {
			return errors.New("error")
		}
		return nil
	}, 3, 0)
	elapsed := time.Since(start)

	if err != nil {
		t.Errorf("Retry() = %v, want nil", err)
	}
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
	if elapsed > 100*time.Millisecond {
		t.Errorf("elapsed = %v, expected < 100ms", elapsed)
	}
}

func TestRetry_DelayBetweenAttempts(t *testing.T) {
	var attempts int32
	start := time.Now()
	err := Retry(func() error {
		atomic.AddInt32(&attempts, 1)
		return errors.New("error")
	}, 3, 50*time.Millisecond)
	elapsed := time.Since(start)

	if err == nil {
		t.Error("Retry() = nil, want error")
	}
	// 3 次尝试，2 次延迟（最后一次失败后不延迟），应该约 100ms
	if elapsed < 80*time.Millisecond {
		t.Errorf("elapsed = %v, expected >= 80ms", elapsed)
	}
}

// ============================================================================
// 边界条件测试
// ============================================================================

func TestDo_NilFunction(t *testing.T) {
	// 传入 nil 函数会导致 panic，应该被捕获
	err := Do(nil)
	if err == nil {
		t.Error("Do(nil) = nil, want error")
	}
}

func TestDoE1_NilFunction(t *testing.T) {
	err := DoE(nil)
	if err == nil {
		t.Error("DoE1(nil) = nil, want error")
	}
}

func TestRetry_ZeroAttempts(t *testing.T) {
	var attempts int32
	err := Retry(func() error {
		atomic.AddInt32(&attempts, 1)
		return nil
	}, 0, 10*time.Millisecond)
	// 0 次尝试，应该直接返回上一次的错误（初始为 nil）
	if err != nil {
		t.Errorf("Retry() with 0 attempts = %v, want nil", err)
	}
	if attempts != 0 {
		t.Errorf("attempts = %d, want 0", attempts)
	}
}
