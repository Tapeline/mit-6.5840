package raft

import "sync"

type Set[T comparable] struct {
	mu    sync.RWMutex
	items map[T]struct{}
}

func NewSet[T comparable]() Set[T] {
	return Set[T]{items: make(map[T]struct{})}
}

func (s *Set[T]) Add(t T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[t] = struct{}{}
}

func (s *Set[T]) Remove(t T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, t)
}

func (s *Set[T]) Has(t T) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.items[t]
	return ok
}

func (s *Set[T]) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.items)
}

func (s *Set[T]) Clear() {
	s.items = make(map[T]struct{})
}
