package dispatcher

import (
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/provider"
)

// Options holds the configuration for the Dispatcher
type Options struct {
	// Stateful mode configuration
	Stateful             bool
	Discovery            provider.NodeDiscoveryI
	Me                   provider.NodeEntryI
	Lock                 provider.DistributedLockI
	WorkerManagerCreator provider.WorkerManagerCreator
	ObjectInit           core.ObjectInitI
	DelegateMethod       func(method string) bool
	BypassMethod         func(method string) bool

	// HoldFlagExpire is the distributed lock TTL. The refresh interval is
	// derived as HoldFlagExpire/4; it is not separately configurable.
	// The default and the zero-value fallback are both 8 hours.
	HoldFlagExpire time.Duration
}

// DefaultOptions returns the default options
func DefaultOptions() *Options {
	return &Options{
		HoldFlagExpire: defaultHoldFlagExpire,
	}
}

// Option is a function that modifies Options
type Option func(*Options) error

// WithStateful enables stateful mode with node discovery and distributed lock
func WithStateful(discovery provider.NodeDiscoveryI, me provider.NodeEntryI, lock provider.DistributedLockI) Option {
	return func(o *Options) error {
		o.Stateful = true
		o.Discovery = discovery
		o.Me = me
		o.Lock = lock
		return nil
	}
}

// WithWorkerManagerCreator sets the WorkerManager creator function
// The creator will be called with the Dispatcher as ManagedObjectFactory after Dispatcher is initialized
// This resolves the circular dependency between Dispatcher and WorkerManager
func WithWorkerManagerCreator(creator provider.WorkerManagerCreator) Option {
	return func(o *Options) error {
		o.WorkerManagerCreator = creator
		return nil
	}
}

// WithObjectInit sets the object initializer
func WithObjectInit(oi core.ObjectInitI) Option {
	return func(o *Options) error {
		o.ObjectInit = oi
		return nil
	}
}

// WithDelegateMethod sets the filter function for methods to delegate
// Only methods for which this function returns true will be delegated
func WithDelegateMethod(f func(method string) bool) Option {
	return func(o *Options) error {
		o.DelegateMethod = f
		return nil
	}
}

// WithBypassMethod sets the filter function for methods to bypass queue
// Methods for which this function returns true will bypass the queue
// WARNING: Bypass methods must be thread-safe
func WithBypassMethod(f func(method string) bool) Option {
	return func(o *Options) error {
		o.BypassMethod = f
		return nil
	}
}

// Apply applies all options to the Options struct
func (o *Options) Apply(opts ...Option) error {
	for _, opt := range opts {
		if err := opt(o); err != nil {
			return err
		}
	}
	return nil
}
