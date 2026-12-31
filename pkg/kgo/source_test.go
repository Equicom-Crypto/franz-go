package kgo

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// A session change that lands after loopFetch loads its session, but before
// loopFetch counts itself as a worker, must not leave the new session without a
// fetch loop. Holding the old session's workersMu parks loopFetch between the
// two. This is not parallel: it looks for the parked goroutine in a stack dump.
func TestLoopFetchSessionChange(t *testing.T) {
	cl, err := NewClient(SeedBrokers("127.0.0.1:0"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	waitFor := func(what string, fn func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !fn(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}

	tps := newTopicsPartitions()
	tps.storeTopics([]string{"foo"})
	c := &cl.consumer
	s := cl.newSource(1)

	before := c.newConsumerSession(tps)
	defer before.cancel()
	c.session.Store(before)

	// Closing the client locks workersMu, so a failure below must unlock it first.
	before.workersMu.Lock()
	unpark := sync.OnceFunc(before.workersMu.Unlock)
	defer unpark()
	s.maybeConsume()
	parked := fmt.Sprintf("(*consumerSession).incWorker(%p", before)
	stacks := make([]byte, 1<<20)
	waitFor("loopFetch to load the first session", func() bool {
		return strings.Contains(string(stacks[:runtime.Stack(stacks, true)]), parked)
	})

	// What stopSession and startNewSession do while no worker is counted.
	before.cancel()
	after := c.newConsumerSession(tps)
	defer after.cancel()
	c.session.Store(after)
	s.maybeConsume()
	unpark()

	waitFor("a fetch loop in the second session", after.fetchManagerStarted.Load)
}
