package sweeplock

import "time"

const (
	defaultInterval    = 5 * time.Second
	defaultMaxInterval = 60 * time.Second
	defaultBatch       = 256
)

type options struct {
	interval    time.Duration
	maxInterval time.Duration
	batch       int
}

func defaultOptions() options {
	return options{
		interval:    defaultInterval,
		maxInterval: defaultMaxInterval,
		batch:       defaultBatch,
	}
}

// Option configures the Lock.
type Option func(*options)

// WithInterval sets the sweep interval (default 5s). It bounds how long a claim
// stays outstanding after the backend recovers.
func WithInterval(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.interval = d
		}
	}
}

// WithMaxInterval sets the backoff ceiling used while the backend stays
// unreachable (default 60s).
func WithMaxInterval(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.maxInterval = d
		}
	}
}

// WithBatch caps how many keys a single sweep attempts (default 256), so a mass
// destroy during an outage cannot turn one sweep into a burst on the backend.
func WithBatch(n int) Option {
	return func(o *options) {
		if n > 0 {
			o.batch = n
		}
	}
}
