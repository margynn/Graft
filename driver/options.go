package driver

import (
	"log/slog"
	"time"
)

// Buffer sizes: internal tuning, not exposed.
const (
	inboxSize   = 512 // inbound envelopes waiting for the loop
	maxInflight = 16  // concurrent Sends per peer
	applySize   = 64  // committed batches waiting for the applier
)

// Option configures the Driver.
type Option func(*options)

type options struct {
	tickInterval             time.Duration
	sendTimeout              time.Duration
	compactionThresholdBytes uint64
	logger                   *slog.Logger
}

func defaults() options {
	return options{
		tickInterval: 100 * time.Millisecond,
		sendTimeout:  150 * time.Millisecond,
		logger:       slog.New(slog.DiscardHandler),
	}
}

// WithTickInterval sets the duration of one logical tick.
func WithTickInterval(tick time.Duration) Option {
	return func(o *options) { o.tickInterval = tick }
}

// WithLogger sets the driver's logger. Default: discard.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) { o.logger = l }
}

// WithSendTimeout bounds each Transport.Send.
func WithSendTimeout(timeout time.Duration) Option {
	return func(o *options) { o.sendTimeout = timeout }
}

func WithCompactionThresholdBytes(n uint64) Option {
	return func(o *options) { o.compactionThresholdBytes = n }
}
