// Package config holds the settings that can be changed without regenerating
// code, and the rules that combine their sources.
//
// Sources, from the lowest to the highest priority: library defaults, protobuf
// options, YAML, environment, Go options. Within one source a more specific
// level wins: a method or consumer overrides its service. The source is
// compared first, so a service-level YAML value overrides a method-level
// protobuf value. A list replaces the list of a lower layer as a whole.
//
// All fields are pointers or slices: nil means "not set here", and an explicit
// zero is a value.
package config

import "time"

// Library defaults. The code generator, App and the standalone runtimes all
// use these values.
const (
	DefaultRPCTimeout        = 5 * time.Second
	DefaultMaxTimeout        = 30 * time.Second
	DefaultMaxAttempts       = 1
	DefaultInitialBackoff    = 100 * time.Millisecond
	DefaultMaxBackoff        = 2 * time.Second
	DefaultServerConcurrency = 256
	DefaultMaxStreams        = 1000
	DefaultStreamWindow      = 64
	DefaultIdleTimeout       = 15 * time.Second

	DefaultCoreConcurrency = 1

	DefaultWorkerConcurrency = 10
	DefaultBatchSize         = 10
	DefaultPullTimeout       = 5 * time.Second
	DefaultAckWait           = 30 * time.Second
	DefaultMaxDeliver        = -1
	DefaultMaxAckPending     = 1000
	DefaultRedeliveryDelay   = time.Second
	DefaultRedeliveryMax     = time.Minute

	DefaultPublishTimeout  = 5 * time.Second
	DefaultShutdownTimeout = 30 * time.Second
)

// Config is the root of one source. In YAML it sits under the "protonats" key.
type Config struct {
	// URL of the NATS server. It may contain credentials and is never logged.
	URL             *string        `cfg:"url"`
	ShutdownTimeout *time.Duration `cfg:"shutdown_timeout"`
	Topology        Topology       `cfg:"topology"`
	Server          Server         `cfg:"server"`
	// Services is keyed by the full protobuf service name.
	Services map[string]Service `cfg:"services"`
}

// Topology configures resource management.
type Topology struct {
	// Mode is auto, validate or manual.
	Mode *string `cfg:"mode"`
}

// Server limits the RPC server as a whole.
type Server struct {
	Concurrency *int `cfg:"concurrency"`
	// QueueSize is how many requests may wait for a free handler. Further
	// requests are refused with ResourceExhausted. Defaults to Concurrency.
	QueueSize *int `cfg:"queue_size"`
	// MaxTimeout caps the time budget requested by a client.
	// It does not apply to streams.
	MaxTimeout *time.Duration `cfg:"max_timeout"`
	// MaxStreams limits open server streams. They do not count towards
	// Concurrency.
	MaxStreams *int `cfg:"max_streams"`
}

// Service holds service-wide settings.
type Service struct {
	// QueueGroup applies to RPC methods and Core consumers.
	QueueGroup *string `cfg:"queue_group"`
	// Concurrency and Timeout apply to unary RPC methods only.
	Concurrency *int           `cfg:"concurrency"`
	Timeout     *time.Duration `cfg:"timeout"`
	// Methods and Consumers are keyed by the protobuf method name.
	Methods   map[string]Method   `cfg:"methods"`
	Consumers map[string]Consumer `cfg:"consumers"`
}

// Method configures one RPC method.
type Method struct {
	QueueGroup *string `cfg:"queue_group"`
	// Timeout is the client's default deadline, and the server's budget for
	// requests that carry no deadline. For a stream it limits the whole stream
	// on both sides; without it, and with 0, a stream has no deadline.
	Timeout        *time.Duration `cfg:"timeout"`
	MaxAttempts    *int           `cfg:"max_attempts"`
	InitialBackoff *time.Duration `cfg:"initial_backoff"`
	MaxBackoff     *time.Duration `cfg:"max_backoff"`
	AttemptTimeout *time.Duration `cfg:"attempt_timeout"`

	// Server streaming only.
	StreamWindow *int           `cfg:"stream_window"`
	IdleTimeout  *time.Duration `cfg:"idle_timeout"`
}

// Consumer configures one event consumer. Only QueueGroup and Concurrency apply
// to Core consumers; QueueGroup does not apply to JetStream.
type Consumer struct {
	QueueGroup  *string `cfg:"queue_group"`
	Concurrency *int    `cfg:"concurrency"`

	// Broker settings.
	AckWait       *time.Duration  `cfg:"ack_wait"`
	MaxDeliver    *int            `cfg:"max_deliver"`
	MaxAckPending *int            `cfg:"max_ack_pending"`
	Backoff       []time.Duration `cfg:"backoff"`

	// Worker settings.
	BatchSize              *int           `cfg:"batch_size"`
	PullTimeout            *time.Duration `cfg:"pull_timeout"`
	MaxProcessingAttempts  *int           `cfg:"max_processing_attempts"`
	InProgressInterval     *time.Duration `cfg:"in_progress_interval"`
	RedeliveryInitialDelay *time.Duration `cfg:"redelivery_initial_delay"`
	RedeliveryMaxDelay     *time.Duration `cfg:"redelivery_max_delay"`
}

// Or returns *p, or def when p is nil.
func Or[T any](p *T, def T) T {
	if p == nil {
		return def
	}
	return *p
}
