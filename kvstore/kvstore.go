package kvstore

import "sync"

type Store struct {
	data map[string]any

	mu sync.RWMutex
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]any),
	}
}

func (s *Store) Set(k string, v any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.data[k] = v
}

func (s *Store) Get(k string) (any, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	v, ok := s.data[k]
	return v, ok
}

func (s *Store) Delete(k string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.data[k]; ok {
		delete(s.data, k)
		return true
	}

	return false
}
