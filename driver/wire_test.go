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
			{Index: 2, Term: 5, Content: graft.EntryNoop{}},
			{Index: 3, Term: 5, Content: graft.EntryPropose{Data: []byte("x")}},
			{
				Index:   4,
				Term:    5,
				Content: graft.EntryPropose{Data: bytes.Repeat([]byte{0xff}, 1<<16)},
			},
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
	"InstallSnapshot": env(&graft.InstallSnapshot{
		Term:              7,
		LeaderID:          1,
		LastIncludedIndex: 42,
		LastIncludedTerm:  6,
	}),
	"InstallSnapshotResponse": env(&graft.InstallSnapshotResponse{Term: 7, LastIncludedIndex: 42}),
	"large values": {
		From: 1 << 63,
		To:   1<<64 - 1,
		Message: &graft.AppendEntries{
			Term:         1<<64 - 1,
			PrevLogIndex: 1 << 62,
			PrevLogTerm:  1 << 61,
			LeaderCommit: 1 << 60,
			Entries: []graft.Entry{
				{Index: 1<<62 + 1, Term: 1<<64 - 1, Content: graft.EntryNoop{}},
			},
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

			got, err := DecodeEnvelope(EncodeEnvelope(want))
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

			b := EncodeEnvelope(e)
			got, err := DecodeEnvelope(b)
			if err != nil {
				t.Fatal(err)
			}
			if again := EncodeEnvelope(got); !bytes.Equal(again, b) {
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
	for typ := graft.MsgInvalid + 1; typ <= graft.MsgInstallSnapshotResponse; typ++ {
		if !covered[typ] {
			t.Errorf("no round-trip case for message type %d", typ)
		}
	}
}

func TestDecodeEnvelopeInvalid(t *testing.T) {
	t.Parallel()

	valid := EncodeEnvelope(env(&graft.TimeoutNow{Term: 1}))
	flipped := bytes.Clone(valid)
	flipped[1] ^= 0xff
	header := func(typ uint64) []byte { return raw(typ, 1, 2) }

	tests := map[string]struct {
		b []byte
	}{
		"nil":                   {b: nil},
		"shorter than checksum": {b: []byte{1, 2, 3}},
		"checksum only":         {b: appendIntegrityChecksum(nil)},
		"truncated":             {b: valid[:len(valid)-1]},
		"corrupted byte":        {b: flipped},
		"invalid type":          {b: appendIntegrityChecksum(header(uint64(graft.MsgInvalid)))},
		"unknown type": {
			b: appendIntegrityChecksum(append(header(uint64(graft.MsgInstallSnapshotResponse)+1), 1)),
		},
		"missing body": {b: appendIntegrityChecksum(header(uint64(graft.MsgTimeoutNow)))},
		"invalid bool": {
			b: appendIntegrityChecksum(append(header(uint64(graft.MsgRequestVoteResponse)), 1, 2)),
		},
		"entry count beyond buffer": {
			b: appendIntegrityChecksum(
				append(header(uint64(graft.MsgAppendEntries)), raw(1, 1, 1, 1, 1<<40)...),
			),
		},
		"entry data beyond buffer": {
			b: appendIntegrityChecksum(
				append(
					header(uint64(graft.MsgAppendEntries)),
					// term, prev, prevTerm, commit, count, then index, term, type, len 100
					raw(1, 1, 1, 1, 1, 1, 1, uint64(graft.EntryTypePropose), 100)...),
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

			if e, err := DecodeEnvelope(tt.b); err == nil {
				t.Fatalf("decoded %+v (%+v), want an error", e, e.Message)
			}
		})
	}
}

// Decoded entries own their Data: the transport may reuse its buffer.
func TestDecodeEnvelopeDoesNotAliasInput(t *testing.T) {
	t.Parallel()

	b := EncodeEnvelope(env(&graft.AppendEntries{
		Term: 1,
		Entries: []graft.Entry{
			{Index: 1, Term: 1, Content: graft.EntryPropose{Data: []byte("abc")}},
		},
	}))
	e, err := DecodeEnvelope(b)
	if err != nil {
		t.Fatal(err)
	}
	clear(b)
	if got := e.Message.(*graft.AppendEntries).Entries[0].Content.(graft.EntryPropose).Data; string(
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
	EncodeEnvelope(env(nil))
}

// Invariant on generated messages: every valid envelope decodes, unchanged. Catches a
// field forgotten, swapped or shifted on either side.
func FuzzEnvelopeRoundTrip(f *testing.F) {
	for typ := graft.MsgInvalid + 1; typ <= graft.MsgInstallSnapshotResponse; typ++ {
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
		m := message(graft.MessageType(typ), a, b, c, d, ok, data)
		if m == nil {
			return
		}
		want := graft.Envelope{From: graft.NodeID(from), To: graft.NodeID(to), Message: m}
		got, err := DecodeEnvelope(EncodeEnvelope(want))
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
		b := EncodeEnvelope(e)
		f.Add(b[:len(b)-4]) // seed without checksum
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		e, err := DecodeEnvelope(appendIntegrityChecksum(body))
		if err != nil {
			return
		}
		got, err := DecodeEnvelope(EncodeEnvelope(e))
		if err != nil {
			t.Fatalf("re-decode: %v", err)
		}
		if !reflect.DeepEqual(normalize(got), normalize(e)) {
			t.Fatalf("got %+v, want %+v", got, e)
		}
	})
}

// message builds a message of type typ from fuzzed values, nil for an unknown type.
func message(typ graft.MessageType, a, b, c, d uint64, ok bool, data []byte) graft.Message {
	switch typ {
	case graft.MsgRequestVote:
		return &graft.RequestVote{
			Term:         graft.Term(a),
			LastLogIndex: graft.Index(b),
			LastLogTerm:  graft.Term(c),
		}
	case graft.MsgRequestVoteResponse:
		return &graft.RequestVoteResponse{Term: graft.Term(a), VoteGranted: ok}
	case graft.MsgPreVote:
		return &graft.PreVote{
			Term:         graft.Term(a),
			LastLogIndex: graft.Index(b),
			LastLogTerm:  graft.Term(c),
		}
	case graft.MsgPreVoteResponse:
		return &graft.PreVoteResponse{Term: graft.Term(a), VoteGranted: ok}
	case graft.MsgAppendEntries:
		m := &graft.AppendEntries{
			Term:         graft.Term(a),
			PrevLogIndex: graft.Index(b),
			PrevLogTerm:  graft.Term(c),
			LeaderCommit: graft.Index(d),
		}
		if ok {
			m.Entries = []graft.Entry{
				{
					Index:   graft.Index(b + 1),
					Term:    graft.Term(a),
					Content: graft.EntryPropose{Data: data},
				},
			}
		}
		return m
	case graft.MsgAppendEntriesResponse:
		return &graft.AppendEntriesResponse{
			Term:          graft.Term(a),
			Success:       ok,
			MatchIndex:    graft.Index(b),
			ConflictTerm:  graft.Term(c),
			ConflictIndex: graft.Index(d),
		}
	case graft.MsgTimeoutNow:
		return &graft.TimeoutNow{Term: graft.Term(a)}
	case graft.MsgInstallSnapshot:
		return &graft.InstallSnapshot{
			Term:              graft.Term(a),
			LeaderID:          graft.NodeID(b),
			LastIncludedIndex: graft.Index(c),
			LastIncludedTerm:  graft.Term(d),
		}
	case graft.MsgInstallSnapshotResponse:
		return &graft.InstallSnapshotResponse{Term: graft.Term(a), LastIncludedIndex: graft.Index(b)}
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
func normalize(e graft.Envelope) graft.Envelope {
	ae, ok := e.Message.(*graft.AppendEntries)
	if !ok {
		return e
	}
	c := *ae
	c.Entries = nil
	for _, x := range ae.Entries {
		if p, ok := x.Content.(graft.EntryPropose); ok && len(p.Data) == 0 {
			x.Content = graft.EntryPropose{}
		}
		c.Entries = append(c.Entries, x)
	}
	e.Message = &c
	return e
}

func chunk(data []byte, done bool) snapshotChunk {
	return snapshotChunk{
		Msg:    env(&graft.InstallSnapshot{Term: 3, LeaderID: 1, LastIncludedIndex: 42, LastIncludedTerm: 2}),
		Offset: 1 << 20,
		Data:   data,
		Done:   done,
	}
}

// Invariant: decode(encode(c)) == c, the envelope included.
func TestSnapshotChunkRoundTrip(t *testing.T) {
	t.Parallel()

	tests := map[string]snapshotChunk{
		"first":       {Msg: chunk(nil, false).Msg, Data: []byte("abc")},
		"middle":      chunk(bytes.Repeat([]byte{0xff}, 1<<16), false),
		"last empty":  chunk(nil, true),
		"last filled": chunk([]byte("z"), true),
	}
	for name, want := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, err := DecodeSnapshotChunk(EncodeSnapshotChunk(want))
			if err != nil {
				t.Fatal(err)
			}
			if len(want.Data) == 0 {
				want.Data = []byte{} // decoded data is never nil
			}
			if !reflect.DeepEqual(*got, want) {
				t.Fatalf("got %+v, want %+v", *got, want)
			}
		})
	}
}

func TestDecodeSnapshotChunkInvalid(t *testing.T) {
	t.Parallel()

	valid := EncodeSnapshotChunk(chunk([]byte("abc"), true))
	body := valid[:len(valid)-4]

	tests := map[string][]byte{
		"nil":            nil,
		"truncated":      valid[:len(valid)-1],
		"missing fields": appendIntegrityChecksum(body[:len(body)-2]),
		"trailing bytes": appendIntegrityChecksum(append(bytes.Clone(body), 0)),
		"not a snapshot": appendIntegrityChecksum(
			append(appendEnvelope(nil, env(&graft.TimeoutNow{Term: 1})), raw(0, 0)...),
		),
		"too large": make([]byte, maxEnvelopeSize+1),
	}
	for name, b := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if c, err := DecodeSnapshotChunk(b); err == nil {
				t.Fatalf("decoded %+v, want an error", c)
			}
		})
	}
}

// Encoding a chunk around another message is a programming error.
func TestEncodeSnapshotChunkWrongMessagePanics(t *testing.T) {
	t.Parallel()

	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	EncodeSnapshotChunk(snapshotChunk{Msg: env(&graft.TimeoutNow{Term: 1})})
}

func TestSnapshotAckRoundTrip(t *testing.T) {
	t.Parallel()

	want := snapshotAck{Index: 1 << 62, Offset: 1 << 40}
	got, err := DecodeSnapshotAck(EncodeSnapshotAck(want))
	if err != nil {
		t.Fatal(err)
	}
	if *got != want {
		t.Fatalf("got %+v, want %+v", *got, want)
	}
	if _, err := DecodeSnapshotAck(appendIntegrityChecksum(raw(1, 2, 3))); err == nil {
		t.Fatal("trailing bytes accepted")
	}
}
