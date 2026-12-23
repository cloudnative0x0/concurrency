package timed_mutex

import (
	"sync"
	"testing"
	"time"
)

var _ sync.Locker = (*TimedMutex)(nil)

func TestTimedMutexNonPositiveTimeout(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		var mu TimedMutex
		if !mu.TryLockFor(timeout) {
			t.Fatalf("free mutex: TryLockFor(%v) failed", timeout)
		}
		if mu.TryLockFor(timeout) || mu.TryLock() {
			t.Fatal("acquired a held mutex")
		}
		mu.Unlock()
	}
}

func TestTimedMutexTimeout(t *testing.T) {
	const timeout = 10 * time.Millisecond
	var mu TimedMutex
	mu.Lock()
	start := time.Now()
	if mu.TryLockFor(timeout) {
		t.Fatal("acquired a held mutex")
	}
	if elapsed := time.Since(start); elapsed < timeout {
		t.Fatalf("returned after %v, before %v", elapsed, timeout)
	}
	if mu.TryLock() {
		t.Fatal("timeout released the original lock")
	}
	mu.Unlock()
	if !mu.TryLock() {
		t.Fatal("timed-out waiter consumed the next lock")
	}
	mu.Unlock()
}

func TestTimedMutexReleaseBeforeTimeout(t *testing.T) {
	var mu TimedMutex
	mu.Lock()
	time.AfterFunc(10*time.Millisecond, mu.Unlock)
	if !mu.TryLockFor(time.Second) {
		t.Fatal("failed to acquire after release")
	}
	defer mu.Unlock()
	if mu.TryLock() {
		t.Fatal("successful timed acquisition did not hold the mutex")
	}
}

func TestTimedMutexMutualExclusion(t *testing.T) {
	const workers, iterations = 16, 500
	var mu TimedMutex
	var wg sync.WaitGroup
	var counter int
	start := make(chan struct{})
	wg.Add(workers)
	for id := range workers {
		go func() {
			defer wg.Done()
			<-start
			for range iterations {
				if id%2 == 0 {
					mu.Lock()
				} else if !mu.TryLockFor(time.Second) {
					t.Error("timed out waiting for the counter")
					return
				}
				counter++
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

func TestTimedMutexUnlockPanics(t *testing.T) {
	var mu TimedMutex
	defer func() {
		if recover() == nil {
			t.Fatal("Unlock on a free mutex did not panic")
		}
	}()
	mu.Unlock()
}
