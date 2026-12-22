package codec

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"reflect"
	"testing"

	"github.com/margynn/graft/core"
)

// envelopes holds one or more cases per message type; TestEnvelopeCoversEveryType keeps it
// exhaustive.
var envelopes = map[string]core.Envelope{
	"RequestVote":      env(&core.RequestVote{Term: 3, LastLogIndex: 7, LastLogTerm: 2}),
	"RequestVote zero": env(&core.RequestVote{}),
	"RequestVoteResponse granted": env(&core.RequestVoteResponse{
		Term:        3,
		VoteGranted: true,
	}),
	"RequestVoteResponse denied": env(&core.RequestVoteResponse{Term: 3}),
	"PreVote":                    env(&core.PreVote{Term: 4, LastLogIndex: 7, LastLogTerm: 2}),
	"PreVoteResponse":            env(&core.PreVoteResponse{Term: 4, VoteGranted: true}),
	"AppendEntries heartbeat": env(&core.AppendEntries{
		Term:         5,
		PrevLogIndex: 9,
		PrevLogTerm:  4,
		LeaderCommit: 8,
	}),
	"AppendEntries entries": env(&core.AppendEntries{
		Term:         5,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		LeaderCommit: 1,
		Entries: []core.Entry{
			{Index: 2, Term: 5, Content: core.EntryNoop{}},
			{Index: 3, Term: 5, Content: core.EntryPropose{Data: []byte("x")}},
			{
				Index:   4,
				Term:    5,
				Content: core.EntryPropose{Data: bytes.Repeat([]byte{0xff}, 1<<16)},
			},
		},
	}),
	"AppendEntriesResponse success": env(&core.AppendEntriesResponse{
		Term:       5,
		Success:    true,
		MatchIndex: 4,
	}),
	"AppendEntriesResponse conflict": env(&core.AppendEntriesResponse{
		Term:          5,
		ConflictTerm:  3,
		ConflictIndex: 2,
	}),
	"TimeoutNow": env(&core.TimeoutNow{Term: 6}),
	"InstallSnapshot": env(&core.InstallSnapshot{
		Term:              7,
		LeaderID:          1,
		LastIncludedIndex: 42,
		LastIncludedTerm:  6,
	}),
	"InstallSnapshotResponse": env(&core.InstallSnapshotResponse{Term: 7, LastIncludedIndex: 42}),
	"large values": {
		From: 1 << 63,
		To:   1<<64 - 1,
		Message: &core.AppendEntries{
			Term:         1<<64 - 1,
			PrevLogIndex: 1 << 62,
			PrevLogTerm:  1 << 61,
			LeaderCommit: 1 << 60,
			Entries: []core.Entry{
				{Index: 1<<62 + 1, Term: 1<<64 - 1, Content: core.EntryNoop{}},
			},
		},
	},
}

func env(m core.Message) core.Envelope {
	return core.Envelope{From: 1, To: 2, Message: m}
}

// Invariant: decode(encode(e)) == e.
func TestEnvelopeRoundTrip(t *testing.T) {
	t.Parallel()

	for name, want := range envelopes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, err := decodeEnv(encodeEnv(want))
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

			b := encodeEnv(e)
			got, err := decodeEnv(b)
			if err != nil {
				t.Fatal(err)
			}
			if again := encodeEnv(got); !bytes.Equal(again, b) {
				t.Fatalf("re-encoded %x, want %x", again, b)
			}
		})
	}
}

// Every sendable MessageType has a round-trip case: adding a message without wire
// support fails here.
func TestEnvelopeCoversEveryType(t *testing.T) {
	t.Parallel()

	covered := map[core.MessageType]bool{}
	for _, e := range envelopes {
		covered[e.Message.Type()] = true
	}
	for typ := core.MsgInvalid + 1; typ <= core.MsgInstallSnapshotResponse; typ++ {
		if !covered[typ] {
			t.Errorf("no round-trip case for message type %d", typ)
		}
	}
}

func TestDecodeEnvelopeInvalid(t *testing.T) {
	t.Parallel()

	valid := encodeEnv(env(&core.TimeoutNow{Term: 1}))
	flipped := bytes.Clone(valid)
	flipped[1] ^= 0xff
	header := func(typ uint64) []byte { return append([]byte{kindEnvelope}, raw(typ, 1, 2)...) }

	tests := map[string]struct {
		b []byte
	}{
		"truncated":      {b: valid[:len(valid)-1]},
		"corrupted byte": {b: flipped},
		"invalid type":   {b: appendIntegrityChecksum(header(uint64(core.MsgInvalid)))},
		"unknown type": {
			b: appendIntegrityChecksum(
				append(header(uint64(core.MsgInstallSnapshotResponse)+1), 1),
			),
		},
		"missing body": {b: appendIntegrityChecksum(header(uint64(core.MsgTimeoutNow)))},
		"invalid bool": {
			b: appendIntegrityChecksum(append(header(uint64(core.MsgRequestVoteResponse)), 1, 2)),
		},
		"entry count beyond buffer": {
			b: appendIntegrityChecksum(
				append(header(uint64(core.MsgAppendEntries)), raw(1, 1, 1, 1, 1<<40)...),
			),
		},
		"entry data beyond buffer": {
			b: appendIntegrityChecksum(
				append(
					header(uint64(core.MsgAppendEntries)),
					// term, prev, prevTerm, commit, count, then index, term, type, len 100
					raw(1, 1, 1, 1, 1, 1, 1, uint64(core.EntryTypePropose), 100)...),
			),
		},
		"trailing bytes": {
			b: appendIntegrityChecksum(append(header(uint64(core.MsgTimeoutNow)), 1, 0)),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if e, err := decodeEnv(tt.b); err == nil {
				t.Fatalf("decoded %+v (%+v), want an error", e, e.Message)
			}
		})
	}
}

// Decoded entries own their Data: the transport may reuse its buffer.
func TestDecodeEnvelopeDoesNotAliasInput(t *testing.T) {
	t.Parallel()

	b := encodeEnv(env(&core.AppendEntries{
		Term: 1,
		Entries: []core.Entry{
			{Index: 1, Term: 1, Content: core.EntryPropose{Data: []byte("abc")}},
		},
	}))
	e, err := decodeEnv(b)
	if err != nil {
		t.Fatal(err)
	}
	clear(b)
	if got := e.Message.(*core.AppendEntries).Entries[0].Content.(core.EntryPropose).Data; string(
		got,
	) != "abc" {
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
	encodeEnv(env(nil))
}

// Invariant on generated messages: every valid envelope decodes, unchanged. Catches a
// field forgotten, swapped or shifted on either side.
func FuzzEnvelopeRoundTrip(f *testing.F) {
	for typ := core.MsgInvalid + 1; typ <= core.MsgInstallSnapshotResponse; typ++ {
		f.Add(
			uint8(typ),
			uint64(1),
			uint64(2),
			uint64(3),
			uint64(4),
			uint64(5),
			uint64(6),
			true,
			[]byte("x"),
		)
	}
	f.Fuzz(func(t *testing.T, typ uint8, from, to, a, b, c, d uint64, ok bool, data []byte) {
		m := message(core.MessageType(typ), a, b, c, d, ok, data)
		if m == nil {
			return
		}
		want := core.Envelope{From: core.NodeID(from), To: core.NodeID(to), Message: m}
		got, err := decodeEnv(encodeEnv(want))
		if err != nil {
			t.Fatalf("valid %T rejected: %v", m, err)
		}
		if !reflect.DeepEqual(normalize(got), normalize(want)) {
			t.Fatalf("got %+v (%+v), want %+v (%+v)", got, got.Message, want, want.Message)
		}
	})
}

// Invariant on arbitrary bodies, behind a valid checksum so the fuzzer reaches the
// parser: decode never panics, and whatever it accepts survives a round trip unchanged.
func FuzzDecodeEnvelope(f *testing.F) {
	for _, e := range envelopes {
		b := encodeEnv(e)
		f.Add(b[:len(b)-4]) // seed without checksum
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		e, err := decodeEnv(appendIntegrityChecksum(body))
		if err != nil {
			return
		}
		got, err := decodeEnv(encodeEnv(e))
		if err != nil {
			t.Fatalf("re-decode: %v", err)
		}
		if !reflect.DeepEqual(normalize(got), normalize(e)) {
			t.Fatalf("got %+v, want %+v", got, e)
		}
	})
}

// message builds a message of type typ from fuzzed values, nil for an unknown type.
func message(typ core.MessageType, a, b, c, d uint64, ok bool, data []byte) core.Message {
	switch typ {
	case core.MsgRequestVote:
		return &core.RequestVote{
			Term:         core.Term(a),
			LastLogIndex: core.Index(b),
			LastLogTerm:  core.Term(c),
		}
	case core.MsgRequestVoteResponse:
		return &core.RequestVoteResponse{Term: core.Term(a), VoteGranted: ok}
	case core.MsgPreVote:
		return &core.PreVote{
			Term:         core.Term(a),
			LastLogIndex: core.Index(b),
			LastLogTerm:  core.Term(c),
		}
	case core.MsgPreVoteResponse:
		return &core.PreVoteResponse{Term: core.Term(a), VoteGranted: ok}
	case core.MsgAppendEntries:
		m := &core.AppendEntries{
			Term:         core.Term(a),
			PrevLogIndex: core.Index(b),
			PrevLogTerm:  core.Term(c),
			LeaderCommit: core.Index(d),
		}
		if ok {
			m.Entries = []core.Entry{
				{
					Index:   core.Index(b + 1),
					Term:    core.Term(a),
					Content: core.EntryPropose{Data: data},
				},
			}
		}
		return m
	case core.MsgAppendEntriesResponse:
		return &core.AppendEntriesResponse{
			Term:          core.Term(a),
			Success:       ok,
			MatchIndex:    core.Index(b),
			ConflictTerm:  core.Term(c),
			ConflictIndex: core.Index(d),
		}
	case core.MsgTimeoutNow:
		return &core.TimeoutNow{Term: core.Term(a)}
	case core.MsgInstallSnapshot:
		return &core.InstallSnapshot{
			Term:              core.Term(a),
			LeaderID:          core.NodeID(b),
			LastIncludedIndex: core.Index(c),
			LastIncludedTerm:  core.Term(d),
		}
	case core.MsgInstallSnapshotResponse:
		return &core.InstallSnapshotResponse{
			Term:              core.Term(a),
			LastIncludedIndex: core.Index(b),
		}
	default:
		return nil
	}
}

// raw encodes vs as uvarints, without checksum.
func raw(vs ...uint64) []byte {
	var b []byte
	for _, v := range vs {
		b = binary.AppendUvarint(b, v)
	}
	return b
}

// normalize maps empty Entries and Data to nil, so nil and empty compare equal.
func normalize(e core.Envelope) core.Envelope {
	ae, ok := e.Message.(*core.AppendEntries)
	if !ok {
		return e
	}
	c := *ae
	c.Entries = nil
	for _, x := range ae.Entries {
		if p, ok := x.Content.(core.EntryPropose); ok && len(p.Data) == 0 {
			x.Content = core.EntryPropose{}
		}
		c.Entries = append(c.Entries, x)
	}
	e.Message = &c
	return e
}

// encodeEnv and decodeEnv wrap an envelope in a Frame.
func encodeEnv(e core.Envelope) []byte { return EncodeFrame(&Envelope{Envelope: e}) }

func decodeEnv(b []byte) (core.Envelope, error) {
	f, err := DecodeFrame(b)
	if err != nil {
		return core.Envelope{}, err
	}
	ef, ok := f.(*Envelope)
	if !ok {
		return core.Envelope{}, fmt.Errorf("decoded %T, want an envelope", f)
	}
	return ef.Envelope, nil
}
