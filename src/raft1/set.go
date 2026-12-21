package raft

import "sync"

type IntSet struct {
	mu    sync.RWMutex
	items map[int]struct{}
}

func MakeIntSet() IntSet {
	return IntSet{items: make(map[int]struct{})}
}

func (s *IntSet) Add(i int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[i] = struct{}{}
}

func (s *IntSet) Remove(i int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, i)
}

func (s *IntSet) Has(i int) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.items[i]
	return ok
}

func (s *IntSet) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.items)
}
