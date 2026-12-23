package timed_mutex

import (
	"sync"
	"time"
)

// TimedMutex provides mutual exclusion with optional bounded waiting.
// The zero value is unlocked. A TimedMutex must not be copied after first use.
type TimedMutex struct {
	once sync.Once
	held chan struct{}
}

func (m *TimedMutex) init() {
	m.once.Do(func() {
		m.held = make(chan struct{}, 1)
	})
}

// Lock waits until it acquires m.
func (m *TimedMutex) Lock() {
	m.init()
	m.held <- struct{}{}
}

// TryLock attempts to acquire m without waiting.
func (m *TimedMutex) TryLock() bool {
	m.init()
	select {
	case m.held <- struct{}{}:
		return true
	default:
		return false
	}
}

// TryLockFor waits up to timeout to acquire m. A non-positive timeout
// is equivalent to TryLock. Only a successful caller should unlock m.
func (m *TimedMutex) TryLockFor(timeout time.Duration) bool {
	// Avoid creating a timer when the mutex is free.
	if m.TryLock() {
		return true
	}
	if timeout <= 0 {
		return false
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case m.held <- struct{}{}:
		return true
	case <-timer.C:
		return false
	}
}

// Unlock releases m. It panics if m is already unlocked.
func (m *TimedMutex) Unlock() {
	m.init()
	select {
	case <-m.held:
	default:
		panic("timed_mutex: unlock of unlocked mutex")
	}
}
