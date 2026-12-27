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
	tickInterval      time.Duration
	sendTimeout       time.Duration
	snapshotter       Snapshotter
	snapshotThreshold uint64 // log bytes that trigger a Snapshot; used only with a snapshotter
	logger            *slog.Logger
	bootstrap         bool
}

func defaults() options {
	return options{
		tickInterval:      100 * time.Millisecond,
		sendTimeout:       250 * time.Millisecond,
		snapshotter:       nil,
		snapshotThreshold: 64 << 20, // 64 MiB
		logger:            slog.New(slog.DiscardHandler),
		bootstrap:         false,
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

// WithSnapshotter enables log compaction and snapshot installation. Default: none, the
// log is never compacted and grows forever. Configure every node the same way: a node
// without a Snapshotter cannot install a snapshot sent by a leader that has one.
func WithSnapshotter(s Snapshotter) Option {
	return func(o *options) { o.snapshotter = s }
}

// WithSnapshotThreshold sets the log size, in bytes, past which the node asks the
// Snapshotter for a snapshot (see core.WithSnapshotThreshold). Default: 64 MiB. Ignored
// without WithSnapshotter.
func WithSnapshotThreshold(bytes uint64) Option {
	return func(o *options) { o.snapshotThreshold = bytes }
}

// WithBootstrap starts a single node cluster {1} with the leader electing himself.
// Required when creating the first node of a new cluster.
func WithBootstrap() Option {
	return func(o *options) { o.bootstrap = true }
}
