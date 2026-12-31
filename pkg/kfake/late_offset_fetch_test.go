package kfake_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	lateFetchTopic = "late-offset-fetch"
	waitLimit      = 15 * time.Second
)

// lateFetchMember is a group member whose first OffsetFetch the broker holds
// until release is called. It tracks whether partition 0 is assigned, and
// counts the times kgo starts using fetched offsets while it is not.
type lateFetchMember struct {
	cl      *kgo.Client
	held    chan struct{} // closed once the first OffsetFetch reached the broker
	release func()

	fetches  atomic.Int32  // OffsetFetch requests the broker received
	assigned atomic.Int32  // OnPartitionsAssigned calls
	canceled chan struct{} // closed once kgo logs that it canceled fetching offsets
	used     chan struct{} // closed once kgo logs that it is using fetched offsets

	cancelOnce sync.Once
	useOnce    sync.Once

	mu      sync.Mutex
	owned   bool
	stale   int     // fetched offsets used while the partition was not assigned
	manage  []error // errors that ended the group session
	revokes int
}

func (*lateFetchMember) Level() kgo.LogLevel { return kgo.LogLevelInfo }

func (m *lateFetchMember) Log(_ kgo.LogLevel, msg string, keyvals ...any) {
	switch msg {
	case "assigning partitions":
		if !slices.ContainsFunc(keyvals, func(v any) bool {
			why, ok := v.(string)
			return ok && strings.HasPrefix(why, "newly fetched offsets for group")
		}) {
			return
		}
		m.mu.Lock()
		if !m.owned {
			m.stale++
		}
		m.mu.Unlock()
		m.useOnce.Do(func() { close(m.used) })
		return
	case "fetch offsets failed due to context cancelation":
	case "fetch offsets failed with non-retryable error":
		// Logged instead if the canceled request returned by the time
		// kgo checked for the cancelation.
		if !slices.ContainsFunc(keyvals, func(v any) bool {
			err, ok := v.(error)
			return ok && errors.Is(err, context.Canceled)
		}) {
			return
		}
	default:
		return
	}
	m.cancelOnce.Do(func() { close(m.canceled) })
}

func (m *lateFetchMember) OnGroupManageError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.manage = append(m.manage, err)
}

// newLateFetchMember produces records to a new cluster and joins a group. The
// onRevoke function, if any, runs in the first OnPartitionsRevoked, after the
// partition is marked as no longer assigned.
func newLateFetchMember(t *testing.T, records int, onRevoke func(context.Context, *lateFetchMember), opts ...kgo.Opt) *lateFetchMember {
	t.Helper()
	c := newCluster(t, kfake.NumBrokers(1), kfake.SeedTopics(1, lateFetchTopic))
	produceNStrings(t, newPlainClient(t, c), lateFetchTopic, records)

	released := make(chan struct{})
	m := &lateFetchMember{
		held:     make(chan struct{}),
		release:  sync.OnceFunc(func() { close(released) }),
		canceled: make(chan struct{}),
		used:     make(chan struct{}),
	}
	c.ControlKey(int16(kmsg.OffsetFetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		if m.fetches.Add(1) == 1 {
			close(m.held)
			c.SleepControl(func() { <-released })
		}
		return nil, nil, false
	})

	m.cl = newPlainClient(t, c, append([]kgo.Opt{
		kgo.ConsumeTopics(lateFetchTopic),
		kgo.ConsumerGroup("late-offset-fetch-group"),
		kgo.Balancers(kgo.RangeBalancer()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(50 * time.Millisecond),
		kgo.HeartbeatInterval(30 * time.Second), // a heartbeat would wait behind the held OffsetFetch
		kgo.WithLogger(m),
		kgo.WithHooks(m),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, p map[string][]int32) {
			m.mu.Lock()
			if len(p[lateFetchTopic]) > 0 {
				m.owned = true
			}
			m.mu.Unlock()
			m.assigned.Add(1)
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, p map[string][]int32) {
			m.mu.Lock()
			if len(p[lateFetchTopic]) > 0 {
				m.owned = false
			}
			m.revokes++
			first := m.revokes == 1
			m.mu.Unlock()
			if first && onRevoke != nil {
				onRevoke(ctx, m)
			}
		}),
	}, opts...)...)
	t.Cleanup(m.release) // runs before the client and cluster close
	return m
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitLimit):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// consume polls until n records arrived, failing on any record or fetched
// offset the member did not have an assignment for, on kgo never logging that
// it used fetched offsets, and on any error that ended the group session. It
// returns the offsets in the order polled.
func (m *lateFetchMember) consume(t *testing.T, n int) []int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	var got []int64
	for len(got) < n && ctx.Err() == nil {
		fs := m.cl.PollFetches(ctx)
		m.mu.Lock()
		owned := m.owned
		m.mu.Unlock()
		fs.EachRecord(func(r *kgo.Record) {
			if !owned {
				t.Errorf("polled offset %d without an assignment", r.Offset)
			}
			got = append(got, r.Offset)
		})
		m.cl.AllowRebalance()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stale > 0 {
		t.Errorf("fetched offsets were used %d times without an assignment", m.stale)
	}
	select {
	case <-m.used:
	default:
		t.Error("kgo never logged that it used fetched offsets: did the message change?")
	}
	if len(m.manage) > 0 {
		t.Errorf("the group session was lost: %v", m.manage)
	}
	return got
}

func offsetRange(from, to int64) []int64 {
	var os []int64
	for o := from; o < to; o++ {
		os = append(os, o)
	}
	return os
}

// An eager member revokes while its OffsetFetch is in flight, and the answer
// arrives before OnPartitionsRevoked returns. The answer belongs to the
// revoked session: using it would fetch partitions the member does not have,
// with cursors that keep moving into the next session.
func TestLateOffsetFetchAfterEagerRevoke(t *testing.T) {
	t.Parallel()
	const records = 10
	for _, tc := range []struct {
		name string
		opts []kgo.Opt
	}{
		{"default", nil},
		{"adjust_fn", []kgo.Opt{kgo.AdjustFetchOffsetsFn(func(_ context.Context, os map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			return os, nil
		})}},
		{"on_offsets_fetched", []kgo.Opt{kgo.OnOffsetsFetched(func(context.Context, *kgo.Client, *kmsg.OffsetFetchResponse) error {
			return nil
		})}},
		{"block_rebalance_on_poll", []kgo.Opt{kgo.BlockRebalanceOnPoll()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := newLateFetchMember(t, records, func(_ context.Context, m *lateFetchMember) {
				m.release()
				select {
				case <-m.canceled:
				case <-m.used: // the late answer was used
				case <-time.After(waitLimit):
					t.Error("offset fetching neither finished nor was canceled")
				}
			}, tc.opts...)
			waitClosed(t, m.held, "the first OffsetFetch")
			m.cl.ForceRebalance()

			if got, want := m.consume(t, records), offsetRange(0, records); !slices.Equal(got, want) {
				t.Errorf("got offsets %v, want %v", got, want)
			}
			// More than two is fine: canceling the first closes its
			// connection, and the client resends whatever was on it.
			if n := m.fetches.Load(); n < 2 {
				t.Errorf("got %d OffsetFetch requests, want one per session", n)
			}
		})
	}
}

// The revoke cancels an OffsetFetch on the connection that commits also use.
// A commit issued by OnPartitionsRevoked must still succeed, and the next
// session must start from it.
func TestCommitInRevokeAfterCanceledOffsetFetch(t *testing.T) {
	t.Parallel()
	const records, committed = 10, 4
	commitErr := make(chan error, 1)
	m := newLateFetchMember(t, records, func(ctx context.Context, m *lateFetchMember) {
		m.release()
		var err error
		m.cl.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{
			lateFetchTopic: {0: {Epoch: -1, Offset: committed}},
		}, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, cerr error) {
			err = cerr
			if err == nil && resp.Topics[0].Partitions[0].ErrorCode != 0 {
				err = errors.New("commit was refused")
			}
		})
		commitErr <- err
	})
	waitClosed(t, m.held, "the first OffsetFetch")
	m.cl.ForceRebalance()

	if got, want := m.consume(t, records-committed), offsetRange(committed, records); !slices.Equal(got, want) {
		t.Errorf("got offsets %v, want %v", got, want)
	}
	select {
	case err := <-commitErr:
		if err != nil {
			t.Errorf("commit in OnPartitionsRevoked: %v", err)
		}
	default:
		t.Error("OnPartitionsRevoked never committed")
	}
}

// The context of AdjustFetchOffsetsFn is canceled when the session begins
// revoking, so a slow function does not hold up the rebalance, and the
// function always returns before OnPartitionsRevoked is called. The error it
// returns for that is not an error of the group.
//
// A cooperative member keeps its partitions across the rebalance, and the next
// session does not report them as added: the canceled fetch must be resumed.
// This cancels the function and not a held OffsetFetch because a cooperative
// member heartbeats 500ms into a session, which would wait behind the request.
func TestRevokeCancelsAdjustFetchOffsets(t *testing.T) {
	t.Parallel()
	const records = 10
	for _, tc := range []struct {
		name     string
		balancer kgo.GroupBalancer
	}{
		{"eager", kgo.RangeBalancer()},
		{"cooperative", kgo.CooperativeStickyBalancer()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var (
				calls    atomic.Int32
				returned atomic.Bool
				entered  = make(chan struct{})
			)
			m := newLateFetchMember(t, records, func(context.Context, *lateFetchMember) {
				if !returned.Load() {
					t.Error("OnPartitionsRevoked ran before AdjustFetchOffsetsFn returned")
				}
			}, kgo.Balancers(tc.balancer), kgo.AdjustFetchOffsetsFn(func(ctx context.Context, os map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
				if calls.Add(1) > 1 {
					return os, nil
				}
				defer returned.Store(true)
				close(entered)
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(waitLimit):
					t.Error("the revoke did not cancel AdjustFetchOffsetsFn")
					return os, nil
				}
			}))
			m.release()
			waitClosed(t, entered, "AdjustFetchOffsetsFn")
			m.cl.ForceRebalance()

			if got, want := m.consume(t, records), offsetRange(0, records); !slices.Equal(got, want) {
				t.Errorf("got offsets %v, want %v", got, want)
			}
		})
	}
}
