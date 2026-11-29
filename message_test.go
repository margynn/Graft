package graft

import "testing"

func TestMessageType(t *testing.T) {
	t.Parallel()

	for want, m := range map[MessageType]Payload{
		MsgRequestVote:           &RequestVote{},
		MsgRequestVoteResponse:   &RequestVoteResponse{},
		MsgPreVote:               &PreVote{},
		MsgPreVoteResponse:       &PreVoteResponse{},
		MsgAppendEntries:         &AppendEntries{},
		MsgAppendEntriesResponse: &AppendEntriesResponse{},
	} {
		if got := m.Type(); got != want {
			t.Fatalf("%T.Type() = %s, want %s", m, got, want)
		}
	}
}
