// Package threadstate tracks what each worker/background goroutine is blocked
// on at any instant. Sampled periodically, these are the simulated equivalent
// of `go tool pprof` goroutine profiles / thread dumps.
package threadstate

import (
	"sync"
	"sync/atomic"
	"time"
)

// Block reasons used across the simulation.
const (
	ReasonRunning   = "" // doing business work or runnable
	ReasonDiskWrite = "disk_write"
	ReasonLockWait  = "lock_wait"
	ReasonQueueWait = "queue_wait" // async queue full, block policy
	ReasonPipeWait  = "pipe_wait"  // stdout pipe full
)

type State struct {
	Name    string
	reason  atomic.Value // string
	Updated atomic.Int64 // unix nano of last reason change
}

func NewState(name string) *State {
	s := &State{Name: name}
	s.reason.Store("")
	s.Updated.Store(time.Now().UnixNano())
	return s
}

func (s *State) Set(reason string) {
	s.reason.Store(reason)
	s.Updated.Store(time.Now().UnixNano())
}

func (s *State) Reason() string { return s.reason.Load().(string) }

type Sample struct {
	Name   string `json:"name"`
	Reason string `json:"reason"`
}

type Registry struct {
	mu     sync.RWMutex
	states []*State
}

func (r *Registry) Register(s *State) {
	r.mu.Lock()
	r.states = append(r.states, s)
	r.mu.Unlock()
}

// Snapshot returns the current reason of every registered goroutine.
func (r *Registry) Snapshot() []Sample {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Sample, len(r.states))
	for i, s := range r.states {
		out[i] = Sample{Name: s.Name, Reason: s.Reason()}
	}
	return out
}

func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.states)
}
