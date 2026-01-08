package kvstore_test

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

// NOTE: These tests are meant to be run with the race detector enabled:
//   go test -race ./...
//
// Without proper synchronization in the Store implementation, these tests may
// appear to pass sometimes, but -race should reliably flag issues.

func TestStore_ConcurrentAccess_NoPanics(t *testing.T) {
	s := NewStore()

	workers := runtime.GOMAXPROCS(0) * 4
	iterations := 2_000

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)

	for w := range workers {
		go func() {
			defer wg.Done()
			<-start

			for i := range iterations {
				// Deterministic key selection but overlapping across workers.
				key := fmt.Sprintf("k-%d", (w+i)%32)

				switch (w + i) % 3 {
				case 0:
					s.Set(key, i)
				case 1:
					_, _ = s.Get(key)
				case 2:
					_ = s.Delete(key)
				}
			}
		}()
	}

	close(start)
	wg.Wait()
}

func TestStore_ConcurrentSetGet_UniqueKeys_AlwaysReadable(t *testing.T) {
	s := NewStore()

	workers := runtime.GOMAXPROCS(0) * 4
	start := make(chan struct{})
	errCh := make(chan error, workers)

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func() {
			defer wg.Done()
			<-start

			key := fmt.Sprintf("worker-%d", w)
			want := w * 1000

			s.Set(key, want)

			// Read your own key repeatedly; this should always succeed.
			for range 500 {
				got, ok := s.Get(key)
				if !ok {
					errCh <- fmt.Errorf("expected ok=true for key=%q", key)
					return
				}
				if got != want {
					errCh <- fmt.Errorf("expected value=%v for key=%q, got %#v", want, key, got)
					return
				}
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)

	// Fail the test in the main goroutine if any worker reported an error.
	for err := range errCh {
		if err != nil {
			t.Fatalf("worker failure: %v", err)
		}
	}
}

func TestStore_ConcurrentReadersWithWriter_SaneValues(t *testing.T) {
	s := NewStore()
	const key = "hot"

	// Seed the key so readers can expect ok=true once started.
	s.Set(key, 0)

	var stop int32
	var writerWG sync.WaitGroup
	var readerWG sync.WaitGroup

	// Writer updates value in a tight loop.
	writerWG.Go(func() {
		for i := 1; atomic.LoadInt32(&stop) == 0; i++ {
			s.Set(key, i)
		}
	})

	// Readers continuously read and assert the value is a valid int.
	readers := runtime.GOMAXPROCS(0) * 4
	readerWG.Add(readers)
	start := make(chan struct{})
	errCh := make(chan error, readers)

	for range readers {
		go func() {
			defer readerWG.Done()
			<-start

			for atomic.LoadInt32(&stop) == 0 {
				v, ok := s.Get(key)
				if !ok {
					errCh <- fmt.Errorf("expected ok=true for key=%q while writer is active", key)
					return
				}
				// If the store isn't properly synchronized, you can observe
				// invalid interface values / type assertion failures (or race detector hits).
				if _, ok := v.(int); !ok {
					errCh <- fmt.Errorf("expected int value for key=%q, got %#v", key, v)
					return
				}
			}
		}()
	}

	close(start)

	// Let the goroutines contend for a bit (without sleeping).
	// We just do some work on the main goroutine to burn CPU cycles deterministically.
	for i := range 200_000 {
		_ = i * 3
	}

	atomic.StoreInt32(&stop, 1)
	readerWG.Wait()
	writerWG.Wait()

	close(errCh)

	// Fail the test in the main goroutine if any reader reported an error.
	for err := range errCh {
		if err != nil {
			t.Fatalf("reader failure: %v", err)
		}
	}
}

func TestStore_ConcurrentDeleteAndSet_EndsInConsistentState(t *testing.T) {
	s := NewStore()
	const key = "flip"

	// Two goroutines: one repeatedly sets, one repeatedly deletes.
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		<-start
		for i := range 50_000 {
			s.Set(key, i)
		}
	}()

	go func() {
		defer wg.Done()
		<-start
		for range 50_000 {
			_ = s.Delete(key)
		}
	}()

	close(start)
	wg.Wait()

	// Final state is nondeterministic (could exist or not), but it must be
	// internally consistent: Get must not panic and if ok==true, value should be an int.
	v, ok := s.Get(key)
	if ok {
		if _, ok := v.(int); !ok {
			t.Fatalf("expected int value for key=%q, got %#v", key, v)
		}
	}
}

func TestStore_SetWithTTL_GetBeforeExpiry_ReturnsValue(t *testing.T) {
	s := NewStore()

	s.SetWithTTL("a", 123, 100*time.Millisecond)

	v, ok := s.Get("a")
	if !ok {
		t.Fatalf("expected ok=true before expiry")
	}
	if v != 123 {
		t.Fatalf("expected value=123, got %#v", v)
	}
}

func TestStore_SetWithTTL_GetAfterExpiry_ReturnsMissing(t *testing.T) {
	s := NewStore()

	s.SetWithTTL("a", 123, 20*time.Millisecond)

	// Cross the expiry boundary.
	time.Sleep(35 * time.Millisecond)

	v, ok := s.Get("a")
	if ok {
		t.Fatalf("expected ok=false after expiry, got ok=true with value=%#v", v)
	}
	if v != nil {
		t.Fatalf("expected value=nil after expiry, got %#v", v)
	}
}

func TestStore_SetWithTTL_ExpiredEntryIsNotVisibleAndIsRemoved(t *testing.T) {
	s := NewStore()

	s.SetWithTTL("a", "value", 10*time.Millisecond)

	time.Sleep(25 * time.Millisecond)

	// First get should miss (lazy expiry).
	_, ok := s.Get("a")
	if ok {
		t.Fatalf("expected ok=false after expiry")
	}

	// Delete should now behave as if key doesn't exist if lazy expiry removed it.
	// This forces you to either delete on Get when expired, or delete during Delete if expired.
	if deleted := s.Delete("a"); deleted {
		t.Fatalf("expected Delete to return false after key expired and was lazily removed")
	}
}

func TestStore_SetWithTTL_TTLZeroOrNegative_TreatedAsImmediatelyExpired(t *testing.T) {
	s := NewStore()

	s.SetWithTTL("zero", "v", 0)
	s.SetWithTTL("neg", "v", -1*time.Second)

	if v, ok := s.Get("zero"); ok || v != nil {
		t.Fatalf("expected zero-ttl key to be immediately expired; got ok=%v value=%#v", ok, v)
	}

	if v, ok := s.Get("neg"); ok || v != nil {
		t.Fatalf("expected negative-ttl key to be immediately expired; got ok=%v value=%#v", ok, v)
	}
}

func TestStore_SetWithTTL_OverwriteExistingKey_RemovesOldExpiry(t *testing.T) {
	s := NewStore()

	// Set with a short TTL.
	s.SetWithTTL("a", "short", 15*time.Millisecond)

	// Overwrite without TTL using Set (should remove expiry and persist).
	s.Set("a", "persist")

	time.Sleep(30 * time.Millisecond)

	v, ok := s.Get("a")
	if !ok {
		t.Fatalf("expected ok=true after overwrite with non-TTL Set")
	}
	if v != "persist" {
		t.Fatalf("expected value=%q, got %#v", "persist", v)
	}
}

func TestStore_SetWithTTL_OverwriteWithNewTTL_UsesNewExpiry(t *testing.T) {
	s := NewStore()

	// First TTL is long-ish.
	s.SetWithTTL("a", "v1", 200*time.Millisecond)
	// Overwrite with a very short TTL.
	s.SetWithTTL("a", "v2", 15*time.Millisecond)

	time.Sleep(30 * time.Millisecond)

	v, ok := s.Get("a")
	if ok {
		t.Fatalf("expected ok=false after overwrite with short TTL, got ok=true value=%#v", v)
	}
	if v != nil {
		t.Fatalf("expected value=nil after expiry, got %#v", v)
	}
}

func TestStore_BackgroundCleanup_RemovesExpiredKeysWithoutGet(t *testing.T) {
	s := NewStore(WithCleanupInterval(5 * time.Millisecond))
	defer s.Close()

	s.SetWithTTL("a", "v", 10*time.Millisecond)
	s.SetWithTTL("b", "v", 10*time.Millisecond)

	// Prove keys are present initially (without calling Get()).
	if got := s.Len(); got != 2 {
		t.Fatalf("expected Len()=2 after inserts, got %d", got)
	}

	// We do NOT call Get() here (Get is allowed to lazily delete).
	// We want to prove the background sweeper removes expired keys.
	deadline := time.NewTimer(250 * time.Millisecond)
	defer deadline.Stop()

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		if s.Len() == 0 {
			return
		}

		select {
		case <-ticker.C:
			// poll again
		case <-deadline.C:
			t.Fatalf("expected background cleanup to remove expired keys; Len()=%d", s.Len())
		}
	}
}

func TestStore_Close_StopsBackgroundCleanup_ButStoreStillUsable(t *testing.T) {
	s := NewStore(WithCleanupInterval(5 * time.Millisecond))

	// Stop sweeper immediately.
	s.Close()

	// Store should still work after Close (Close only stops the background goroutine).
	s.SetWithTTL("a", "v", 10*time.Millisecond)

	if got := s.Len(); got != 1 {
		t.Fatalf("expected Len()=1 after insert, got %d", got)
	}

	// Wait long enough that cleanup would have run if it was still active.
	time.Sleep(50 * time.Millisecond)

	// Don't call Get() (it can lazily delete). We only observe via Len().
	if got := s.Len(); got != 1 {
		t.Fatalf("expected no background cleanup after Close; want Len()=1, got %d", got)
	}
}

func TestStore_Close_IsIdempotent(t *testing.T) {
	s := NewStore(WithCleanupInterval(5 * time.Millisecond))

	// Should be safe to call multiple times (no panic / deadlock).
	s.Close()
	s.Close()
	s.Close()
}

func TestStore_Delete_ExpiredKey_ReturnsFalseAndRemoves(t *testing.T) {
	s := NewStore()

	s.SetWithTTL("k", "v", 10*time.Millisecond)
	time.Sleep(25 * time.Millisecond)

	// Delete should treat expired as non-existent, but should also ensure it is removed.
	if deleted := s.Delete("k"); deleted {
		t.Fatalf("expected Delete to return false for expired key")
	}

	// Subsequent Get should miss.
	v, ok := s.Get("k")
	if ok || v != nil {
		t.Fatalf("expected missing after deleting expired key; got ok=%v value=%#v", ok, v)
	}

	// And Len should be 0 since we forced removal via Delete path.
	if got := s.Len(); got != 0 {
		t.Fatalf("expected Len()=0 after deleting expired key, got %d", got)
	}
}

func TestStore_SetWithTTL_TTLZero_DoesNotIncreaseLenAndIsNotVisible(t *testing.T) {
	s := NewStore()

	s.SetWithTTL("k", "v", 0)

	// It should not be visible.
	v, ok := s.Get("k")
	if ok || v != nil {
		t.Fatalf("expected key with ttl=0 to be immediately expired; got ok=%v value=%#v", ok, v)
	}

	// And it should not hang around (we want to avoid junk accumulation for clearly-invalid TTL).
	// This test forces you to either:
	//  - not insert at all for ttl<=0, OR
	//  - insert but eagerly delete in SetWithTTL.
	if got := s.Len(); got != 0 {
		t.Fatalf("expected Len()=0 after SetWithTTL ttl=0, got %d", got)
	}
}

func TestStore_SetWithTTL_TTLNegative_DoesNotIncreaseLenAndIsNotVisible(t *testing.T) {
	s := NewStore()

	s.SetWithTTL("k", "v", -1*time.Second)

	v, ok := s.Get("k")
	if ok || v != nil {
		t.Fatalf("expected key with negative ttl to be immediately expired; got ok=%v value=%#v", ok, v)
	}

	if got := s.Len(); got != 0 {
		t.Fatalf("expected Len()=0 after SetWithTTL negative ttl, got %d", got)
	}
}

func TestStore_Set_OverwritesTTL_EntryBecomesPersistent(t *testing.T) {
	s := NewStore()

	s.SetWithTTL("k", "ttl", 15*time.Millisecond)
	s.Set("k", "persist")

	time.Sleep(30 * time.Millisecond)

	v, ok := s.Get("k")
	if !ok {
		t.Fatalf("expected ok=true after overwriting TTL key with Set")
	}
	if v != "persist" {
		t.Fatalf("expected value=%q, got %#v", "persist", v)
	}
}

func TestStore_SetWithTTL_OverwritesPersistent_EntryExpires(t *testing.T) {
	s := NewStore()

	s.Set("k", "persist")
	s.SetWithTTL("k", "ttl", 10*time.Millisecond)

	time.Sleep(25 * time.Millisecond)

	v, ok := s.Get("k")
	if ok || v != nil {
		t.Fatalf("expected overwritten key to expire; got ok=%v value=%#v", ok, v)
	}
}

func TestStore_Len_DoesNotAutoDecreaseWithoutTouchOrSweep(t *testing.T) {
	// This test locks in a useful semantic:
	// Len() reports how many entries are currently stored in the map.
	// Expired entries may remain until touched (Get/Delete) or swept (background cleanup).
	s := NewStore()
	s.SetWithTTL("k", "v", 10*time.Millisecond)

	if got := s.Len(); got != 1 {
		t.Fatalf("expected Len()=1 after SetWithTTL, got %d", got)
	}

	time.Sleep(25 * time.Millisecond)

	// Without calling Get/Delete, Len may still be 1 (lazy deletion).
	// This is allowed/expected in this model.
	if got := s.Len(); got != 1 {
		t.Fatalf("expected Len() to remain 1 without touch/sweep; got %d", got)
	}

	// Touch it via Delete to force cleanup.
	_ = s.Delete("k")
	if got := s.Len(); got != 0 {
		t.Fatalf("expected Len()=0 after Delete touch, got %d", got)
	}
}

func TestStore_Len_DecreasesAfterBackgroundSweep(t *testing.T) {
	s := NewStore(WithCleanupInterval(5 * time.Millisecond))
	defer s.Close()

	s.SetWithTTL("a", "v", 10*time.Millisecond)
	s.SetWithTTL("b", "v", 10*time.Millisecond)

	if got := s.Len(); got != 2 {
		t.Fatalf("expected Len()=2 after inserts, got %d", got)
	}

	// Wait until sweep deletes them.
	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		if s.Len() == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}

	t.Fatalf("expected Len()=0 after background sweep; got %d", s.Len())
}
