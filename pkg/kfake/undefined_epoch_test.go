package kfake_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

const (
	undefinedEnd int64 = -1      // the leader does not know the epoch
	healthyEnd   int64 = 1 << 40 // the leader has everything we consumed

	// The client pauses one second between two questions. A little less is allowed for timer and arrival jitter.
	minPause = 900 * time.Millisecond

	// Stopping must not wait for this. It is raised above the default, so that a stop that hangs until the next
	// allowed metadata update clearly fails.
	slowMetadata = 20 * time.Second
	promptStop   = 3 * time.Second
)

// epochLeader answers every OffsetForLeaderEpoch request with a scripted end offset per partition and logs when each
// partition was asked about. If hold is set, answers wait until it is closed.
type epochLeader struct {
	hold chan struct{}

	mu    sync.Mutex
	ends  map[int32]int64
	asked map[int32][]time.Time
}

func scriptEpochs(c *kfake.Cluster) *epochLeader {
	l := &epochLeader{ends: make(map[int32]int64), asked: make(map[int32][]time.Time)}
	c.ControlKey(keyOffsetForLeaderEpoch, func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if l.hold != nil {
			defer c.SleepControl(func() { <-l.hold })
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		resp := req.ResponseKind().(*kmsg.OffsetForLeaderEpochResponse)
		for _, rt := range req.(*kmsg.OffsetForLeaderEpochRequest).Topics {
			st := kmsg.NewOffsetForLeaderEpochResponseTopic()
			st.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				l.asked[rp.Partition] = append(l.asked[rp.Partition], time.Now())
				sp := kmsg.NewOffsetForLeaderEpochResponseTopicPartition()
				sp.Partition, sp.LeaderEpoch, sp.EndOffset = rp.Partition, rp.LeaderEpoch, healthyEnd
				if end, ok := l.ends[rp.Partition]; ok {
					sp.EndOffset = end
				}
				if sp.EndOffset == undefinedEnd {
					sp.LeaderEpoch = -1
				}
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	return l
}

func (l *epochLeader) set(partition int32, end int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ends[partition] = end
}

func (l *epochLeader) times(partition int32) []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.asked[partition])
}

func (l *epochLeader) awaitAsked(t *testing.T, partition int32, n int) {
	t.Helper()
	eventually(t, "epoch questions", func() bool { return len(l.times(partition)) >= n })
}

// expectQuiet checks that the partition is not asked about any more, for longer than one pause.
func (l *epochLeader) expectQuiet(t *testing.T, partition int32) {
	t.Helper()
	time.Sleep(500 * time.Millisecond) // a request that was already sent can still arrive
	before := len(l.times(partition))
	time.Sleep(2500 * time.Millisecond)
	if after := len(l.times(partition)); after != before {
		t.Errorf("partition %d was asked about %d more times after it was stopped", partition, after-before)
	}
}

// poller polls in the background and keeps the offsets and errors per partition.
type poller struct {
	mu      sync.Mutex
	offsets map[int32][]int64
	errs    []error
}

func startPoller(t *testing.T, cl *kgo.Client) *poller {
	p := &poller{offsets: make(map[int32][]int64)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			fs := cl.PollFetches(ctx)
			if fs.IsClientClosed() || ctx.Err() != nil {
				return
			}
			p.mu.Lock()
			fs.EachError(func(_ string, _ int32, err error) { p.errs = append(p.errs, err) })
			fs.EachRecord(func(r *kgo.Record) { p.offsets[r.Partition] = append(p.offsets[r.Partition], r.Offset) })
			p.mu.Unlock()
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return p
}

func (p *poller) got(partition int32) []int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.offsets[partition])
}

func (p *poller) errors() []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.errs)
}

func (p *poller) await(t *testing.T, partition int32, want ...int64) {
	t.Helper()
	eventually(t, "records", func() bool { return len(p.got(partition)) >= len(want) })
	expectOffsets(t, p.got(partition), want...)
}

// consumeThenLose consumes offsets 0 to 2 of both partitions, then moves partition 0 to a leader that does not know
// the epoch we consumed, and adds offsets 3 and 4 there that were not consumed yet.
func consumeThenLose(t *testing.T, topic string, opts ...kgo.Opt) (*kfake.Cluster, []string, *epochLeader, *kgo.Client, *poller) {
	t.Helper()
	c, seeds := startCluster(t, topic, 2)
	leader := scriptEpochs(c)
	leader.hold = make(chan struct{})
	producePartition(t, seeds, topic, 0, 3)
	producePartition(t, seeds, topic, 1, 3)
	cl := newClient(t, append([]kgo.Opt{
		kgo.SeedBrokers(seeds...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {
			0: kgo.NewOffset().At(0),
			1: kgo.NewOffset().At(0),
		}}),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()), // a reset would skip offsets 3 and 4
	}, opts...)...)
	p := startPoller(t, cl)
	p.await(t, 0, 0, 1, 2)
	p.await(t, 1, 0, 1, 2)
	leader.set(0, undefinedEnd)
	moveLeader(t, c, topic, 0)
	producePartition(t, seeds, topic, 0, 2)
	close(leader.hold) // only now, so that a reset cannot run before offsets 3 and 4 exist
	return c, seeds, leader, cl, p
}

// TestUndefinedEpochKeepsOffset is the main case: the offset is kept, the question is repeated with a pause, the other
// partition goes on, and once the leader knows the epoch nothing was skipped or repeated.
func TestUndefinedEpochKeepsOffset(t *testing.T) {
	t.Parallel()
	const topic = "undefined-epoch-keep"
	rec := new(cursorRecorder)
	c, seeds, leader, _, p := consumeThenLose(t, topic, kgo.KeepOffsetOnUndefinedEpoch(), kgo.WithHooks(rec))

	var mu sync.Mutex
	var lists int
	c.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
		mu.Lock()
		defer mu.Unlock()
		lists++
		return nil, nil, false
	})

	leader.awaitAsked(t, 0, 1)
	resolved := len(rec.snapshot())
	want := []int64{0, 1, 2}
	for i := 2; i <= 4; i++ { // the other partition delivers a new record during every pause
		producePartition(t, seeds, topic, 1, 1)
		want = append(want, int64(i+1))
		p.await(t, 1, want...)
		if n := len(leader.times(0)); n >= i+1 {
			t.Errorf("a record of the healthy partition took until question %d", n)
		}
		leader.awaitAsked(t, 0, i)
	}
	expectOffsets(t, p.got(0), 0, 1, 2)
	if n := len(rec.snapshot()); n != resolved {
		t.Errorf("the hooks were called without an answer: %+v", rec.snapshot()[resolved:])
	}

	leader.set(0, healthyEnd)
	p.await(t, 0, 0, 1, 2, 3, 4)
	if errs := p.errors(); len(errs) > 0 {
		t.Errorf("polling returned errors: %v", errs)
	}
	mu.Lock()
	if lists != 0 {
		t.Errorf("the client listed offsets %d times, so it reset the partition", lists)
	}
	mu.Unlock()
	asked := leader.times(0)
	for i := 1; i < len(asked); i++ {
		if d := asked[i].Sub(asked[i-1]); d < minPause {
			t.Errorf("question %d came %v after the last one, want a pause of about 1s", i+1, d)
		}
	}
	events := rec.snapshot()
	expectPairs(t, events, topicID(t, seeds, topic))
	last := events[len(events)-2:]
	if last[0].epoch != 1 || last[1].partition != 0 || last[1].offset != 3 || last[1].cause != nil {
		t.Errorf("got %+v, want partition 0 validated at leader epoch 1 and offset 3 without a cause", last)
	}
}

// TestUndefinedEpochDefault pins the behavior without the option: data loss is reported once and the partition is
// reset, which here skips offsets 3 and 4.
func TestUndefinedEpochDefault(t *testing.T) {
	t.Parallel()
	const topic = "undefined-epoch-default"
	rec := new(cursorRecorder)
	_, seeds, leader, cl, p := consumeThenLose(t, topic, kgo.WithHooks(rec))
	if on := cl.OptValue(kgo.KeepOffsetOnUndefinedEpoch); on != false {
		t.Errorf("the option is %v by default", on)
	}
	eventually(t, "the data loss error", func() bool { return len(p.errors()) > 0 })
	var edl *kgo.ErrDataLoss
	if errs := p.errors(); len(errs) != 1 || !errors.As(errs[0], &edl) || edl.ConsumedTo != 3 || edl.ResetTo != -1 {
		t.Fatalf("got errors %v, want one data loss from 3 to -1", errs)
	}
	eventually(t, "the reset to the end", func() bool {
		return count(rec.snapshot(), func(e cursorEvent) bool { return e.resolved && e.partition == 0 && e.offset == 5 }) > 0
	})
	time.Sleep(1500 * time.Millisecond) // longer than the pause, so a retry would have been seen
	if n := len(leader.times(0)); n != 1 {
		t.Errorf("the leader was asked %d times, want 1", n)
	}
	producePartition(t, seeds, topic, 0, 1)
	p.await(t, 0, 0, 1, 2, 5)
}

// TestUndefinedEpochThenDataLoss checks that a real cut is still reported once the leader can tell.
func TestUndefinedEpochThenDataLoss(t *testing.T) {
	t.Parallel()
	_, _, leader, cl, p := consumeThenLose(t, "undefined-epoch-loss", kgo.KeepOffsetOnUndefinedEpoch())
	if on := cl.OptValue(kgo.KeepOffsetOnUndefinedEpoch); on != true {
		t.Errorf("the option is %v after setting it", on)
	}
	leader.awaitAsked(t, 0, 2)
	if errs := p.errors(); len(errs) > 0 {
		t.Fatalf("polling returned errors before the leader could tell: %v", errs)
	}
	leader.set(0, 1)
	p.await(t, 0, 0, 1, 2, 1, 2, 3, 4)
	var edl *kgo.ErrDataLoss
	if errs := p.errors(); len(errs) != 1 || !errors.As(errs[0], &edl) || edl.ConsumedTo != 3 || edl.ResetTo != 1 {
		t.Fatalf("got errors %v, want one data loss from 3 to 1", errs)
	}
}

// TestUndefinedEpochStops checks everything that takes the partition away or moves it: the call returns promptly even
// though metadata is fresh, and the retries end.
func TestUndefinedEpochStops(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		stop func(*kgo.Client, string)
		want []int64 // for partition 0
	}{
		{"remove", func(cl *kgo.Client, topic string) {
			cl.RemoveConsumePartitions(map[string][]int32{topic: {0}})
		}, []int64{0, 1, 2}},
		{"purge", func(cl *kgo.Client, topic string) { cl.PurgeTopicsFromClient(topic) }, []int64{0, 1, 2}},
		{"close", func(cl *kgo.Client, _ string) { cl.Close() }, []int64{0, 1, 2}},
		{"set offsets", func(cl *kgo.Client, topic string) {
			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 1}}})
		}, []int64{0, 1, 2, 1, 2, 3, 4}},
	} {
		// Once in the pause, and once about when the question is asked again.
		for _, when := range []struct {
			name  string
			after time.Duration
		}{{"in pause", 300 * time.Millisecond}, {"at retry", time.Second}} {
			t.Run(test.name+" "+when.name, func(t *testing.T) {
				t.Parallel()
				const topic = "undefined-epoch-stop"
				_, _, leader, cl, p := consumeThenLose(t, topic,
					kgo.KeepOffsetOnUndefinedEpoch(), kgo.MetadataMinAge(slowMetadata), kgo.MetadataMaxAge(2*slowMetadata))
				leader.awaitAsked(t, 0, 1)
				time.Sleep(when.after)
				start := time.Now()
				test.stop(cl, topic)
				if took := time.Since(start); took > promptStop {
					t.Errorf("stopping took %v", took)
				}
				p.await(t, 0, test.want...)
				leader.expectQuiet(t, 0)
				expectOffsets(t, p.got(0), test.want...)
			})
		}
	}
}

// purgeOnAnswer purges the topic once the client read the first epoch answer, and before the client uses it.
type purgeOnAnswer struct {
	topic  string
	cl     chan *kgo.Client
	purged chan struct{}
	once   sync.Once
}

func (p *purgeOnAnswer) OnBrokerRead(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	if key != keyOffsetForLeaderEpoch {
		return
	}
	p.once.Do(func() {
		(<-p.cl).PurgeTopicsFromClient(p.topic)
		close(p.purged)
	})
}

// TestUndefinedEpochPurgedWhileAnswered checks that the client does not use a topic that was purged before an answer
// for it is handled. It crashed if it did.
func TestUndefinedEpochPurgedWhileAnswered(t *testing.T) {
	t.Parallel()
	const topic = "undefined-epoch-purge"
	c, seeds := startCluster(t, topic, 1)
	leader := scriptEpochs(c)
	leader.set(0, undefinedEnd)
	hook := &purgeOnAnswer{topic: topic, cl: make(chan *kgo.Client, 1), purged: make(chan struct{})}
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.KeepOffsetOnUndefinedEpoch(), kgo.WithHooks(hook),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(2).WithEpoch(0)}}))
	hook.cl <- cl
	select {
	case <-hook.purged:
	case <-time.After(waitLimit):
		t.Fatal("the topic was not purged")
	}
	leader.expectQuiet(t, 0)
}

// TestUndefinedEpochStopsWithoutAnswer revokes the partition while the leader does not answer at all.
func TestUndefinedEpochStopsWithoutAnswer(t *testing.T) {
	t.Parallel()
	const topic = "undefined-epoch-silent"
	c, seeds := startCluster(t, topic, 1)
	leader := scriptEpochs(c)
	leader.hold = make(chan struct{})
	t.Cleanup(func() { close(leader.hold) })
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.KeepOffsetOnUndefinedEpoch(),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(2).WithEpoch(0)}}))
	leader.awaitAsked(t, 0, 1)
	start := time.Now()
	cl.RemoveConsumePartitions(map[string][]int32{topic: {0}})
	if took := time.Since(start); took > promptStop {
		t.Errorf("stopping took %v", took)
	}
}

// TestUndefinedEpochAssigned covers a partition that starts with an offset and epoch, so it was never fetched, while
// the other partition moves and restarts the consumer session several times.
func TestUndefinedEpochAssigned(t *testing.T) {
	t.Parallel()
	const topic = "undefined-epoch-assigned"
	c, seeds := startCluster(t, topic, 2)
	leader := scriptEpochs(c)
	leader.set(0, undefinedEnd)
	producePartition(t, seeds, topic, 0, 4)
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.KeepOffsetOnUndefinedEpoch(), fastMetadata(),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {
			0: kgo.NewOffset().At(2).WithEpoch(0),
			1: kgo.NewOffset().At(0),
		}}))
	p := startPoller(t, cl)
	leader.awaitAsked(t, 0, 1)
	var want []int64
	for i := int64(0); i < 3; i++ {
		moveLeader(t, c, topic, 1)
		producePartition(t, seeds, topic, 1, 1)
		want = append(want, i)
		p.await(t, 1, want...)
	}
	leader.awaitAsked(t, 0, 3)
	leader.set(0, healthyEnd)
	p.await(t, 0, 2, 3)
	if errs := p.errors(); len(errs) > 0 {
		t.Errorf("polling returned errors: %v", errs)
	}
}

// TestUndefinedEpochRevoked covers a rebalance. The second member cannot validate epochs, so every question that comes
// after the revoke is from the first member.
func TestUndefinedEpochRevoked(t *testing.T) {
	t.Parallel()
	const topic, group = "undefined-epoch-revoke", "undefined-epoch-group"
	c, seeds := startCluster(t, topic, 2)
	leader := scriptEpochs(c)
	producePartition(t, seeds, topic, 0, 3)
	producePartition(t, seeds, topic, 1, 3)

	revoked := make(chan int32, 4)
	groupOpts := []kgo.Opt{
		kgo.SeedBrokers(seeds...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.HeartbeatInterval(100 * time.Millisecond),
	}
	first := newClient(t, append(groupOpts, kgo.KeepOffsetOnUndefinedEpoch(),
		kgo.MetadataMinAge(slowMetadata), kgo.MetadataMaxAge(2*slowMetadata),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			for _, part := range m[topic] {
				revoked <- part
			}
		}))...)
	p := startPoller(t, first)
	p.await(t, 0, 0, 1, 2)
	p.await(t, 1, 0, 1, 2)
	leader.set(0, undefinedEnd)
	leader.set(1, undefinedEnd)
	moveLeader(t, c, topic, 0)
	moveLeader(t, c, topic, 1)
	producePartition(t, seeds, topic, 0, 1)
	producePartition(t, seeds, topic, 1, 1)
	leader.awaitAsked(t, 0, 1)
	leader.awaitAsked(t, 1, 1)

	noEpochs := kversion.Stable()
	noEpochs.SetMaxKeyVersion(keyOffsetForLeaderEpoch, -1)
	second := startPoller(t, newClient(t, append(groupOpts, kgo.MaxVersions(noEpochs))...))
	var lost int32
	select {
	case lost = <-revoked:
	case <-time.After(waitLimit):
		t.Fatal("no partition was revoked")
	}
	// The second member can only get the partition once the first one gave it up.
	eventually(t, "the second member to consume the revoked partition", func() bool { return len(second.got(lost)) > 0 })
	leader.expectQuiet(t, lost)
	expectOffsets(t, p.got(lost), 0, 1, 2)

	kept := 1 - lost
	leader.awaitAsked(t, kept, len(leader.times(kept))+1) // the kept partition is still being asked about
	leader.set(kept, healthyEnd)
	p.await(t, kept, 0, 1, 2, 3)
}

// TestUndefinedEpochWithoutQuestion covers a follower that is behind (KIP-392) while nothing was consumed yet. The
// client then asks about epoch -1, which every broker answers with -1. Retrying would never end, so the option does
// not apply and the partition is reset as without it.
func TestUndefinedEpochWithoutQuestion(t *testing.T) {
	t.Parallel()
	const topic = "undefined-epoch-follower"
	c, seeds := startCluster(t, topic, 1)
	producePartition(t, seeds, topic, 0, 4)
	leader := scriptEpochs(c)
	leader.set(0, undefinedEnd)
	leaderID := c.LeaderFor(topic, 0)
	c.SetFollowers(topic, 0, []int32{1 - leaderID})

	var redirected, refused bool
	c.ControlKey(keyFetch, func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.FetchRequest)
		if len(req.Topics) == 0 || refused {
			return nil, nil, false
		}
		onLeader := c.CurrentNode() == leaderID
		sp := kmsg.NewFetchResponseTopicPartition()
		switch {
		case onLeader && !redirected:
			redirected = true
			sp.PreferredReadReplica = 1 - leaderID
		case !onLeader:
			refused = true
			sp.ErrorCode = kerr.OffsetOutOfRange.Code
		default:
			return nil, nil, false
		}
		st := kmsg.NewFetchResponseTopic()
		st.Topic, st.TopicID = req.Topics[0].Topic, req.Topics[0].TopicID
		st.Partitions = append(st.Partitions, sp)
		resp := req.ResponseKind().(*kmsg.FetchResponse)
		resp.Topics = append(resp.Topics, st)
		return resp, nil, true
	})
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.KeepOffsetOnUndefinedEpoch(), kgo.Rack("r"),
		kgo.DisableFetchSessions(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(2)}}))
	p := startPoller(t, cl)
	p.await(t, 0, 0, 1, 2, 3)
	if n := len(leader.times(0)); n != 1 {
		t.Errorf("the leader was asked %d times, want 1", n)
	}
}
