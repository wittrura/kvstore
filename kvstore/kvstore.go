package kvstore

type Store struct {
	data map[string]any
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]any),
	}
}

func (s *Store) Set(k string, v any) {
	s.data[k] = v
}

func (s *Store) Get(k string) (any, bool) {
	v, ok := s.data[k]
	return v, ok
}

func (s *Store) Delete(k string) bool {
	if _, ok := s.data[k]; ok {
		delete(s.data, k)
		return true
	}

	return false
}
