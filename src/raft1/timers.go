package raft

import (
	"math/rand"
	"sync"
	"time"
)

type Timer struct {
	mu            sync.Mutex
	constantDelay int64
	randomDelay   int64
	firesAt       int64
}

func NewTimer() Timer {
	return Timer{}
}

func (t Timer) OfConstantDelayMs(d int64) Timer {
	t.constantDelay = d
	return t
}

func (t Timer) OfRandomDelayMs(d int64) Timer {
	t.randomDelay = d
	return t
}

func (t *Timer) generate() int64 {
	return t.constantDelay + (rand.Int63() % t.randomDelay)
}

func (t *Timer) WindUp() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.firesAt = time.Now().UnixMilli() + t.generate()
}

func (t *Timer) ShouldFireNow() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return time.Now().UnixMilli() >= t.firesAt
}

func (t *Timer) Sleep() {
	t.mu.Lock()
	dur := t.generate()
	defer t.mu.Unlock()
	time.Sleep(time.Duration(dur) * time.Millisecond)
}
