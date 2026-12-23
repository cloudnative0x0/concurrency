package spinlock_mutex

import (
	"runtime"
	"sync/atomic"
)

// SpinlockMutex is a spin lock for short critical sections.
// Its zero value is unlocked. Do not copy it after first use.
type SpinlockMutex struct {
	locked atomic.Bool
}

// Lock retries until it acquires m, yielding while another goroutine holds it.
func (m *SpinlockMutex) Lock() {
	for !m.TryLock() {
		// Avoid repeated read-modify-write operations while the lock is held.
		for m.locked.Load() {
			runtime.Gosched()
		}
	}
}

// TryLock makes one attempt to acquire m without waiting.
func (m *SpinlockMutex) TryLock() bool {
	return m.locked.CompareAndSwap(false, true)
}

// Unlock releases m. It panics if m is already unlocked.
func (m *SpinlockMutex) Unlock() {
	if !m.locked.Swap(false) {
		panic("spinlock_mutex: unlock of unlocked mutex")
	}
}
