package driver

import "time"

// Buffer sizes: internal tuning, not exposed.
const (
	inboxSize   = 512 // inbound envelopes waiting for the loop
	mailboxSize = 4   // outbound envelopes per peer
	applySize   = 64  // committed batches waiting for the applier
)

// Option configures the Driver.
type Option func(*options)

type options struct {
	tickInterval time.Duration
	sendTimeout  time.Duration
}

func defaults() options {
	return options{
		tickInterval: 100 * time.Millisecond,
		sendTimeout:  150 * time.Millisecond,
	}
}

// WithTickInterval sets the duration of one logical tick.
func WithTickInterval(tick time.Duration) Option {
	return func(o *options) { o.tickInterval = tick }
}

// WithSendTimeout bounds each Transport.Send.
func WithSendTimeout(timeout time.Duration) Option {
	return func(o *options) { o.sendTimeout = timeout }
}
