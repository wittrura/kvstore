package kvstore

import (
	"context"
	"sync"
	"time"
)

type Store struct {
	data map[string]entry

	ctx             context.Context
	cancel          context.CancelFunc
	cleanupInterval time.Duration

	mu sync.RWMutex
}

func NewStore(opts ...option) *Store {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Store{
		data:   make(map[string]entry),
		ctx:    ctx,
		cancel: cancel,
	}

	for _, opt := range opts {
		opt(s)
	}

	go s.clean()

	return s
}

func (s *Store) clean() {
	if s.cleanupInterval == 0 {
		return
	}

	ticker := time.NewTicker(s.cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case t := <-ticker.C:
			s.mu.Lock()
			for k, e := range s.data {
				if e.isExpired(t) {
					delete(s.data, k)
				}
			}
			s.mu.Unlock()
		}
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

	s.data[k] = entry{value: v, expireAt: time.Now().Add(ttl)}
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

	if e, ok := s.data[k]; ok {
		delete(s.data, k)

		if e.isExpired(time.Now()) {
			return false
		}
		return true
	}

	return false
}

func (s *Store) Close() {
	s.cancel()
}

func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.data)
}

type entry struct {
	value    any
	expireAt time.Time
}

func (e entry) isExpired(t time.Time) bool {
	// if expireAt is not set, it will never expire
	if e.expireAt.IsZero() {
		return false
	}

	return !t.Before(e.expireAt)
}

type option func(*Store)

func WithCleanupInterval(t time.Duration) option {
	if t <= 0 {
		t = 0
	}

	return func(s *Store) {
		s.cleanupInterval = t
	}
}
