package kvstore_test

import (
	"testing"

	. "example.com/kvstore/kvstore"
)

func TestStore_SetThenGet_ReturnsValue(t *testing.T) {
	s := NewStore()

	s.Set("a", 123)

	v, ok := s.Get("a")
	if !ok {
		t.Fatalf("expected ok=true for existing key")
	}
	if v != 123 {
		t.Fatalf("expected value=123, got %#v", v)
	}
}

func TestStore_Get_MissingKey_ReturnsOkFalse(t *testing.T) {
	s := NewStore()

	v, ok := s.Get("missing")
	if ok {
		t.Fatalf("expected ok=false for missing key, got ok=true with value=%#v", v)
	}
	if v != nil {
		t.Fatalf("expected value=nil for missing key, got %#v", v)
	}
}

func TestStore_Set_OverwritesExistingKey(t *testing.T) {
	s := NewStore()

	s.Set("a", "first")
	s.Set("a", "second")

	v, ok := s.Get("a")
	if !ok {
		t.Fatalf("expected ok=true for existing key")
	}
	if v != "second" {
		t.Fatalf("expected value=%q, got %#v", "second", v)
	}
}

func TestStore_Delete_ExistingKey_ReturnsTrueAndRemoves(t *testing.T) {
	s := NewStore()

	s.Set("a", "value")

	deleted := s.Delete("a")
	if !deleted {
		t.Fatalf("expected Delete to return true for existing key")
	}

	v, ok := s.Get("a")
	if ok {
		t.Fatalf("expected ok=false after deletion, got ok=true with value=%#v", v)
	}
	if v != nil {
		t.Fatalf("expected value=nil after deletion, got %#v", v)
	}
}

func TestStore_Delete_MissingKey_ReturnsFalse(t *testing.T) {
	s := NewStore()

	deleted := s.Delete("missing")
	if deleted {
		t.Fatalf("expected Delete to return false for missing key")
	}
}

func TestStore_CanStoreDifferentValueTypes(t *testing.T) {
	s := NewStore()

	cases := []struct {
		name  string
		key   string
		value any
	}{
		{"int", "i", 42},
		{"string", "s", "hello"},
		{"bool", "b", true},
		{"struct", "st", struct {
			A int
			B string
		}{A: 1, B: "x"}},
		{"nil", "n", nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s.Set(tc.key, tc.value)

			got, ok := s.Get(tc.key)
			if !ok {
				t.Fatalf("expected ok=true for key %q", tc.key)
			}
			if got != tc.value {
				t.Fatalf("expected value=%#v, got %#v", tc.value, got)
			}
		})
	}
}
