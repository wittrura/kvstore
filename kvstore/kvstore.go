package kvstore

import (
	"sync"
	"time"
)

type entry struct {
	value       any
	expireAfter time.Time
}

func (e entry) isExpired(t time.Time) bool {
	// if expireAfter is not set, it will never expire
	if e.expireAfter.IsZero() {
		return false
	}

	return t.After(e.expireAfter)
}

type Store struct {
	data map[string]entry

	mu sync.RWMutex
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]entry),
	}
}

func (s *Store) Set(k string, v any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.data[k] = entry{value: v} // ttl?
}

func (s *Store) SetWithTTL(k string, v any, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.data[k] = entry{value: v, expireAfter: time.Now().Add(ttl)}
}

func (s *Store) Get(k string) (any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.data[k]

	if e.isExpired(time.Now()) {
		delete(s.data, k)
		return nil, false
	}

	return e.value, ok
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
