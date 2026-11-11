package naming

import (
	"strconv"
	"testing"
	"time"
)

func TestDefaultBackoff(t *testing.T) {
	maxInt := int(^uint(0) >> 1)
	for _, tc := range []struct {
		attempt   int
		discovery time.Duration
		register  time.Duration
	}{
		{-maxInt - 1, time.Second, time.Second},
		{-1, time.Second, time.Second},
		{0, time.Second, time.Second},
		{1, time.Second, time.Second},
		{2, 2 * time.Second, 2 * time.Second},
		{3, 4 * time.Second, 4 * time.Second},
		{4, 8 * time.Second, 8 * time.Second},
		{5, 10 * time.Second, 16 * time.Second},
		{6, 10 * time.Second, 30 * time.Second},
		{7, 10 * time.Second, 30 * time.Second},
		{34, 10 * time.Second, 30 * time.Second},
		{35, 10 * time.Second, 30 * time.Second},
		{64, 10 * time.Second, 30 * time.Second},
		{65, 10 * time.Second, 30 * time.Second},
		{10000, 10 * time.Second, 30 * time.Second},
		{maxInt, 10 * time.Second, 30 * time.Second},
	} {
		t.Run(strconv.Itoa(tc.attempt), func(t *testing.T) {
			if got := DefaultDiscoveryBackoff(tc.attempt); got != tc.discovery {
				t.Errorf("DefaultDiscoveryBackoff(%d) = %v, want %v", tc.attempt, got, tc.discovery)
			}
			if got := DefaultRegisterBackoff(tc.attempt); got != tc.register {
				t.Errorf("DefaultRegisterBackoff(%d) = %v, want %v", tc.attempt, got, tc.register)
			}
		})
	}
}
