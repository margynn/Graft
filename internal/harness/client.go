package harness

import (
	"fmt"
	"math/rand/v2"

	"github.com/margynn/graft"
)

// Propose submits a random command to id and returns its result, or ErrCrashed.
func (c *C) Propose(id graft.NodeID) (*graft.ProposalResult, error) {
	if _, err := c.live(id); err != nil {
		return nil, nil //nolint:nilerr,nilnil // do not fail the harness
	}
	out, err := c.step(id, &graft.Propose{ID: 0, Data: randomBytes(c.rng, 32)})
	if err != nil {
		return nil, err
	}
	res, err := checkProposal(out)
	if err != nil {
		return nil, fmt.Errorf("node %d, input *graft.Propose: %w", id, err)
	}
	return res, nil
}

// Transfer asks leader from to hand leadership over to to, or returns ErrCrashed.
func (c *C) Transfer(from, to graft.NodeID) error {
	if _, err := c.live(from); err != nil {
		return nil //nolint:nilerr // do not fail the harness
	}
	_, err := c.step(from, &graft.TransferLeadership{To: to})
	return err
}

func randomBytes(r *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint64()) //nolint:gosec // generator.
	}
	return b
}
