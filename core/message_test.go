package core

import "testing"

func TestAppendEntriesHasContiguousEntries(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		message AppendEntries
		want    bool
	}{
		"empty log heartbeat": {
			want: true,
		},
		"heartbeat": {
			message: AppendEntries{PrevLogIndex: 5},
			want:    true,
		},
		"starts at one": {
			message: AppendEntries{
				Entries: []Entry{
					{Index: 1, Content: EntryNoop{}},
					{Index: 2, Content: EntryNoop{}},
				},
			},
			want: true,
		},
		"follows prefix": {
			message: AppendEntries{
				PrevLogIndex: 5,
				Entries: []Entry{
					{Index: 6, Content: EntryNoop{}},
					{Index: 7, Content: EntryNoop{}},
				},
			},
			want: true,
		},
		"wrong first index": {
			message: AppendEntries{
				PrevLogIndex: 5,
				Entries:      []Entry{{Index: 5, Content: EntryNoop{}}},
			},
		},
		"reversed": {
			message: AppendEntries{
				Entries: []Entry{
					{Index: 2, Content: EntryNoop{}},
					{Index: 1, Content: EntryNoop{}},
				},
			},
		},
		"gap": {
			message: AppendEntries{
				Entries: []Entry{
					{Index: 1, Content: EntryNoop{}},
					{Index: 3, Content: EntryNoop{}},
				},
			},
		},
		"duplicate": {
			message: AppendEntries{
				Entries: []Entry{
					{Index: 1, Content: EntryNoop{}},
					{Index: 1, Content: EntryNoop{}},
				},
			},
		},
		"zero index": {
			message: AppendEntries{
				Entries: []Entry{{Index: 0, Content: EntryNoop{}}},
			},
		},
		"maximum index": {
			message: AppendEntries{
				PrevLogIndex: ^Index(0) - 1,
				Entries:      []Entry{{Index: ^Index(0)}},
			},
			want: true,
		},
		"overflow at first entry": {
			message: AppendEntries{
				PrevLogIndex: ^Index(0),
				Entries:      []Entry{{Index: 0, Content: EntryNoop{}}},
			},
		},
		"overflow within entries": {
			message: AppendEntries{
				PrevLogIndex: ^Index(0) - 1,
				Entries:      []Entry{{Index: ^Index(0)}, {Index: 0, Content: EntryNoop{}}},
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if got := tt.message.hasContiguousEntries(); got != tt.want {
				t.Errorf("hasContiguousEntries() = %v, want %v", got, tt.want)
			}
		})
	}
}
