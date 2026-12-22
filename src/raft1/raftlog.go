package raft

type Log[T any] struct {
	entries []LogEntry[T]
}

type LogEntry[T any] struct {
	Term TermNo
	Data T
}

func NewLog[T any]() Log[T] {
	return Log[T]{[]LogEntry[T]{{Term: 0}}}
}

func (l *Log[T]) LastLoggedTerm() TermNo {
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

func (l *Log[T]) LastLoggedIndex() LogIndex {
	return LogIndex(len(l.entries) - 1)
}

func (l *Log[T]) Append(e LogEntry[T]) LogIndex {
	l.entries = append(l.entries, e)
	return l.LastLoggedIndex()
}

// DiscardFrom Discard all entries starting from i
func (l *Log[T]) DiscardFrom(i LogIndex) {
	l.entries = l.entries[:i]
}

func (l *Log[T]) Has(i LogIndex) bool {
	return i >= 0 && int(i) < len(l.entries)
}

func (l *Log[T]) At(i LogIndex) LogEntry[T] {
	return l.entries[i]
}

func (l *Log[T]) From(i LogIndex) []LogEntry[T] {
	return l.entries[i:]
}
