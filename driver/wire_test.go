package driver

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/margynn/graft"
)

// envelopes holds one or more cases per message type; TestEnvelopeCoversEveryType keeps it
// exhaustive.
var envelopes = map[string]graft.Envelope{
	"RequestVote":      env(&graft.RequestVote{Term: 3, LastLogIndex: 7, LastLogTerm: 2}),
	"RequestVote zero": env(&graft.RequestVote{}),
	"RequestVoteResponse granted": env(&graft.RequestVoteResponse{
		Term:        3,
		VoteGranted: true,
	}),
	"RequestVoteResponse denied": env(&graft.RequestVoteResponse{Term: 3}),
	"PreVote":                    env(&graft.PreVote{Term: 4, LastLogIndex: 7, LastLogTerm: 2}),
	"PreVoteResponse":            env(&graft.PreVoteResponse{Term: 4, VoteGranted: true}),
	"AppendEntries heartbeat": env(&graft.AppendEntries{
		Term:         5,
		PrevLogIndex: 9,
		PrevLogTerm:  4,
		LeaderCommit: 8,
	}),
	"AppendEntries entries": env(&graft.AppendEntries{
		Term:         5,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		LeaderCommit: 1,
		Entries: []graft.Entry{
			{Index: 2, Term: 5},
			{Index: 3, Term: 5, Data: []byte("x")},
			{Index: 4, Term: 5, Data: bytes.Repeat([]byte{0xff}, 1<<16)},
		},
	}),
	"AppendEntriesResponse success": env(&graft.AppendEntriesResponse{
		Term:       5,
		Success:    true,
		MatchIndex: 4,
	}),
	"AppendEntriesResponse conflict": env(&graft.AppendEntriesResponse{
		Term:          5,
		ConflictTerm:  3,
		ConflictIndex: 2,
	}),
	"TimeoutNow": env(&graft.TimeoutNow{Term: 6}),
	"large values": {
		From: 1 << 63,
		To:   1<<64 - 1,
		Message: &graft.AppendEntries{
			Term:         1<<64 - 1,
			PrevLogIndex: 1 << 62,
			PrevLogTerm:  1 << 61,
			LeaderCommit: 1 << 60,
			Entries:      []graft.Entry{{Index: 1<<62 + 1, Term: 1<<64 - 1}},
		},
	},
}

func env(m graft.Message) graft.Envelope {
	return graft.Envelope{From: 1, To: 2, Message: m}
}

// Invariant: decode(encode(e)) == e.
func TestEnvelopeRoundTrip(t *testing.T) {
	t.Parallel()

	for name, want := range envelopes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, err := decodeEnvelope(encodeEnvelope(want))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(normalize(got), normalize(want)) {
				t.Fatalf("got %+v (%+v), want %+v (%+v)", got, got.Message, want, want.Message)
			}
		})
	}
}

// Invariant: encoding is deterministic and stable across a round trip:
// encode(decode(encode(e))) == encode(e).
func TestEnvelopeReencode(t *testing.T) {
	t.Parallel()

	for name, e := range envelopes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			b := encodeEnvelope(e)
			got, err := decodeEnvelope(b)
			if err != nil {
				t.Fatal(err)
			}
			if again := encodeEnvelope(got); !bytes.Equal(again, b) {
				t.Fatalf("re-encoded %x, want %x", again, b)
			}
		})
	}
}

// Every sendable MessageType has a round-trip case: adding a message without wire
// support fails here.
func TestEnvelopeCoversEveryType(t *testing.T) {
	t.Parallel()

	covered := map[graft.MessageType]bool{}
	for _, e := range envelopes {
		covered[e.Message.Type()] = true
	}
	for typ := graft.MsgInvalid + 1; typ <= graft.MsgTimeoutNow; typ++ {
		if !covered[typ] {
			t.Errorf("no round-trip case for message type %d", typ)
		}
	}
}

func TestDecodeEnvelopeInvalid(t *testing.T) {
	t.Parallel()

	valid := encodeEnvelope(env(&graft.TimeoutNow{Term: 1}))
	flipped := bytes.Clone(valid)
	flipped[1] ^= 0xff
	header := func(typ uint64) []byte { return raw(envelopeV1, typ, 1, 2) }

	tests := map[string]struct {
		b []byte
	}{
		"nil":                   {b: nil},
		"shorter than checksum": {b: []byte{1, 2, 3}},
		"checksum only":         {b: appendIntegrityChecksum(nil)},
		"truncated":             {b: valid[:len(valid)-1]},
		"corrupted byte":        {b: flipped},
		"unknown version": {
			b: appendIntegrityChecksum(raw(envelopeV1+1, uint64(graft.MsgTimeoutNow), 1, 2, 1)),
		},
		"invalid type": {b: appendIntegrityChecksum(header(uint64(graft.MsgInvalid)))},
		"unknown type": {
			b: appendIntegrityChecksum(append(header(uint64(graft.MsgTimeoutNow)+1), 1)),
		},
		"type overflow": {
			b: appendIntegrityChecksum(append(header(256+uint64(graft.MsgTimeoutNow)), 1)),
		},
		"missing body": {b: appendIntegrityChecksum(header(uint64(graft.MsgTimeoutNow)))},
		"invalid bool": {
			b: appendIntegrityChecksum(append(header(uint64(graft.MsgRequestVoteResponse)), 1, 2)),
		},
		"entry count beyond buffer": {
			b: appendIntegrityChecksum(
				append(header(uint64(graft.MsgAppendEntries)), raw(1, 1, 1, 1, 1<<40)[1:]...),
			),
		},
		"entry data beyond buffer": {
			b: appendIntegrityChecksum(
				append(
					header(uint64(graft.MsgAppendEntries)),
					raw(1, 1, 1, 1, 1, 1, 1, 100)[1:]...),
			),
		},
		"too large": {b: make([]byte, maxEnvelopeSize+1)},
		"trailing bytes": {
			b: appendIntegrityChecksum(append(header(uint64(graft.MsgTimeoutNow)), 1, 0)),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if e, err := decodeEnvelope(tt.b); err == nil {
				t.Fatalf("decoded %+v (%+v), want an error", e, e.Message)
			}
		})
	}
}

// Decoded entries own their Data: the transport may reuse its buffer.
func TestDecodeEnvelopeDoesNotAliasInput(t *testing.T) {
	t.Parallel()

	b := encodeEnvelope(env(&graft.AppendEntries{
		Term:    1,
		Entries: []graft.Entry{{Index: 1, Term: 1, Data: []byte("abc")}},
	}))
	e, err := decodeEnvelope(b)
	if err != nil {
		t.Fatal(err)
	}
	clear(b)
	if got := e.Message.(*graft.AppendEntries).Entries[0].Data; string(got) != "abc" {
		t.Fatalf("Data = %q after reusing the input buffer, want %q", got, "abc")
	}
}

// Encoding an envelope without message is a programming error.
func TestEncodeEnvelopeNilMessagePanics(t *testing.T) {
	t.Parallel()

	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	encodeEnvelope(env(nil))
}

// Invariant on arbitrary input: decode never panics, and whatever it accepts survives a
// round trip unchanged.
func FuzzDecodeEnvelope(f *testing.F) {
	for _, e := range envelopes {
		f.Add(encodeEnvelope(e))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		e, err := decodeEnvelope(b)
		if err != nil {
			return
		}
		got, err := decodeEnvelope(encodeEnvelope(e))
		if err != nil {
			t.Fatalf("re-decode: %v", err)
		}
		if !reflect.DeepEqual(normalize(got), normalize(e)) {
			t.Fatalf("got %+v, want %+v", got, e)
		}
	})
}

// raw encodes version as uvarint followed by vs as uvarints, without checksum.
func raw(version uint64, vs ...uint64) []byte {
	b := binary.AppendUvarint(nil, version)
	for _, v := range vs {
		b = binary.AppendUvarint(b, v)
	}
	return b
}

// normalize maps empty Entries and Data to nil, so nil and empty compare equal.
func normalize(e graft.Envelope) graft.Envelope {
	ae, ok := e.Message.(*graft.AppendEntries)
	if !ok {
		return e
	}
	c := *ae
	c.Entries = nil
	for _, x := range ae.Entries {
		if len(x.Data) == 0 {
			x.Data = nil
		}
		c.Entries = append(c.Entries, x)
	}
	e.Message = &c
	return e
}
