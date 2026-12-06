package harness

import "fmt"

// Option configures New.
type Option func(*options)

type options struct {
	chaos ChaosConfig // zero value: chaos disabled
	seed  uint64
}

// ChaosConfig defines chaos probabilities as percentages in [0, 100].
// Message faults apply only to messages allowed by the topology.
// Chaos never reconnects an isolated node.
type ChaosConfig struct {
	// Drop is the chance that a message is lost.
	Drop int

	// Duplicate is the chance that a message is delivered a second time,
	// at least one tick after the first delivery.
	Duplicate int

	// Shuffle is the chance that this tick's messages are delivered in random order.
	Shuffle int

	// Delay is the chance of adding one tick of latency. The chance is
	// evaluated again after each added tick.
	Delay int

	// Crash is the per-tick chance that a live node crashes.
	Crash int

	// Restart is the per-tick chance that a node crashed by chaos restarts.
	Restart int
}

// WithSeed makes the randomness deterministic. Default 0.
func WithSeed(seed uint64) Option {
	return func(o *options) { o.seed = seed }
}

// WithChaos enables random faults (see ChaosConfig). New fails if a percentage is out of
// range.
func WithChaos(p ChaosConfig) Option {
	return func(o *options) { o.chaos = p }
}

// validate checks every percentage is in [0, 100].
func (p ChaosConfig) validate() error {
	for _, field := range []struct {
		name  string
		value int
	}{
		{"drop", p.Drop},
		{"duplicate", p.Duplicate},
		{"shuffle", p.Shuffle},
		{"delay", p.Delay},
		{"crash", p.Crash},
		{"restart", p.Restart},
	} {
		if field.value < 0 || field.value > 100 {
			return fmt.Errorf("chaos %s: %d out of [0, 100]", field.name, field.value)
		}
	}
	return nil
}
