package spinlock_mutex

import (
	"runtime"
	"sync"
	"testing"
)

var _ sync.Locker = (*SpinlockMutex)(nil)

func TestSpinlockMutexZeroValue(t *testing.T) {
	var mu SpinlockMutex
	if !mu.TryLock() {
		t.Fatal("zero-value mutex should be free")
	}
	mu.Unlock()

	mu.Lock()
	if mu.TryLock() {
		t.Fatal("TryLock acquired a held mutex")
	}
	mu.Unlock()

	if !mu.TryLock() {
		t.Fatal("TryLock failed after Unlock")
	}
	mu.Unlock()
}

func TestSpinlockMutexTryLockSingleWinner(t *testing.T) {
	const workers = 16
	var mu SpinlockMutex
	start := make(chan struct{})
	results := make(chan bool, workers)
	for range workers {
		go func() {
			<-start
			results <- mu.TryLock()
		}()
	}
	close(start)

	// Keep the lock held until every contender has made its one attempt.
	winners := 0
	for range workers {
		if <-results {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("got %d successful attempts, want 1", winners)
	}
	mu.Unlock()
}

func TestSpinlockMutexMutualExclusion(t *testing.T) {
	const workers, iterations = 8, 500
	var mu SpinlockMutex
	var wg sync.WaitGroup
	var counter int
	start := make(chan struct{})
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			<-start
			for i := range iterations {
				mu.Lock()
				value := counter
				if i%100 == 0 {
					// Give contenders a chance to run during the update.
					runtime.Gosched()
				}
				counter = value + 1
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()
	if counter != workers*iterations {
		t.Fatalf("counter = %d, want %d", counter, workers*iterations)
	}
}

func TestSpinlockMutexUnlockPanics(t *testing.T) {
	for _, name := range []string{"never locked", "double unlock"} {
		t.Run(name, func(t *testing.T) {
			var mu SpinlockMutex
			if name == "double unlock" {
				mu.Lock()
				mu.Unlock()
			}
			defer func() {
				if recover() == nil {
					t.Fatal("Unlock on a free mutex did not panic")
				}
			}()
			mu.Unlock()
		})
	}
}
