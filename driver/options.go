package driver

import "time"

// Option configures driver.
type Option func(*options)

type options struct {
	tickInterval time.Duration
	sendTimeout  time.Duration
	inboxSize    int
	mailboxSize  int
	applySize    int
}

func WithTickInterval(tick time.Duration) Option {
	return func(o *options) { o.tickInterval = tick }
}

func WithSendTimeout(timeout time.Duration) Option {
	return func(o *options) { o.sendTimeout = timeout }
}

func WithInboxSize(s int) Option {
	return func(o *options) { o.inboxSize = s }
}

func WithMailboxSize(m int) Option {
	return func(o *options) { o.mailboxSize = m }
}

func WithApplySize(a int) Option {
	return func(o *options) { o.applySize = a }
}
