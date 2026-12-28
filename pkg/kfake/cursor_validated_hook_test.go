package kfake_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// cursorEvent is one hook call. Exactly one of validated and resolved is true.
type cursorEvent struct {
	validated bool
	resolved  bool
	topic     string
	partition int32
	topicID   [16]byte
	epoch     int32
	offset    int64
	cause     error
}

// cursorRecorder logs both cursor hooks in the order they are called.
type cursorRecorder struct {
	mu     sync.Mutex
	events []cursorEvent
}

func (r *cursorRecorder) add(e cursorEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *cursorRecorder) snapshot() []cursorEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]cursorEvent(nil), r.events...)
}

func (r *cursorRecorder) OnFetchCursorValidated(topic string, partition int32, topicID [16]byte, leaderEpoch int32) {
	r.add(cursorEvent{validated: true, topic: topic, partition: partition, topicID: topicID, epoch: leaderEpoch})
}

func (r *cursorRecorder) OnFetchPositionResolved(topic string, partition int32, offset int64, leaderEpoch int32, cause error) {
	r.add(cursorEvent{resolved: true, topic: topic, partition: partition, offset: offset, epoch: leaderEpoch, cause: cause})
}

// validatedOnly implements only the new hook, so NewClient must accept it alone.
type validatedOnly struct{ rec *cursorRecorder }

func (v validatedOnly) OnFetchCursorValidated(topic string, partition int32, topicID [16]byte, leaderEpoch int32) {
	v.rec.OnFetchCursorValidated(topic, partition, topicID, leaderEpoch)
}

// eventually polls cond until it is true or the wait limit passes.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(waitLimit); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func startCluster(t *testing.T, topic string, partitions int32) (*kfake.Cluster, []string) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(2), kfake.SeedTopics(partitions, topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, c.ListenAddrs()
}

// moveLeader moves the partition to the other of the two brokers, which raises its leader epoch by one.
func moveLeader(t *testing.T, c *kfake.Cluster, topic string, partition int32) {
	t.Helper()
	if err := c.MoveTopicPartition(topic, partition, 1-c.LeaderFor(topic, partition)); err != nil {
		t.Fatal(err)
	}
}

// metadata returns what the brokers say about the topic.
func metadata(t *testing.T, seeds []string, topic string) *kmsg.MetadataResponse {
	t.Helper()
	cl := newClient(t, kgo.SeedBrokers(seeds...))
	req := kmsg.NewPtrMetadataRequest()
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func topicID(t *testing.T, seeds []string, topic string) [16]byte {
	t.Helper()
	id := metadata(t, seeds, topic).Topics[0].TopicID
	if id == ([16]byte{}) {
		t.Fatal("the fake broker returned no topic ID")
	}
	return id
}

// producePartition produces n records to one partition.
func producePartition(t *testing.T, seeds []string, topic string, partition int32, n int) {
	t.Helper()
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	for i := 0; i < n; i++ {
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: partition, Value: []byte("v")}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

// expectPairs checks that every resolution directly follows a validation of the same partition with the expected ID.
func expectPairs(t *testing.T, events []cursorEvent, id [16]byte) {
	t.Helper()
	for i, e := range events {
		if e.validated && e.topicID != id {
			t.Errorf("event %d has topic ID %x, want %x", i, e.topicID, id)
		}
		if !e.resolved {
			continue
		}
		if i == 0 || !events[i-1].validated || events[i-1].topic != e.topic || events[i-1].partition != e.partition {
			t.Errorf("resolution %d does not directly follow a validation of its partition: %+v", i, events)
		}
	}
}

func count(events []cursorEvent, keep func(cursorEvent) bool) (n int) {
	for _, e := range events {
		if keep(e) {
			n++
		}
	}
	return n
}

func fastMetadata() kgo.Opt { return kgo.MetadataMinAge(50 * time.Millisecond) }

// TestCursorValidatedHookBeforeResolution covers the three sites that also resolve a position: a listed offset, an
// exact offset, and SetOffsets on a partition in use. The partition starts at leader epoch 2, so a hard-coded or
// record epoch does not pass.
func TestCursorValidatedHookBeforeResolution(t *testing.T) {
	t.Parallel()
	const topic = "cursor-hook-sites"
	for _, test := range []struct {
		name  string
		start kgo.Offset
		seek  bool
		want  []int64
	}{
		{"listed", kgo.NewOffset().AtStart(), false, []int64{0, 1, 2, 3}},
		{"exact", kgo.NewOffset().At(2), false, []int64{2, 3}},
		{"set offsets", kgo.NewOffset().AtStart(), true, []int64{0, 1, 2, 3}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c, seeds := startCluster(t, topic, 1)
			producePartition(t, seeds, topic, 0, 4)
			moveLeader(t, c, topic, 0)
			moveLeader(t, c, topic, 0)

			rec := new(cursorRecorder)
			cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.WithHooks(rec),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: test.start}}))
			expectOffsets(t, pollOffsets(t, cl, len(test.want)), test.want...)
			wantPairs := 1
			if test.seek {
				cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 3}}})
				expectOffsets(t, pollOffsets(t, cl, 1), 3)
				wantPairs = 2
			}

			events := rec.snapshot()
			if len(events) != 2*wantPairs {
				t.Fatalf("got %d events, want %d: %+v", len(events), 2*wantPairs, events)
			}
			expectPairs(t, events, topicID(t, seeds, topic))
			for _, e := range events {
				if e.topic != topic || e.partition != 0 || e.validated && e.epoch != 2 {
					t.Errorf("event %+v, want partition 0 validated at leader epoch 2", e)
				}
			}
		})
	}
}

// TestCursorValidatedHookOnMoveWithoutEpoch covers the fourth site: a position without a known epoch moves to a new
// leader epoch. Only the validation hook is called, only for the partition that is consumed, and a client that
// implements nothing but this hook is accepted.
func TestCursorValidatedHookOnMoveWithoutEpoch(t *testing.T) {
	t.Parallel()
	const topic = "cursor-hook-move"
	c, seeds := startCluster(t, topic, 2)
	both, only := new(cursorRecorder), new(cursorRecorder)
	assign := kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}})
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.WithHooks(both, validatedOnly{only}), fastMetadata(), assign)
	eventually(t, "the first resolution", func() bool { return len(both.snapshot()) >= 2 })

	moveLeader(t, c, topic, 1) // not consumed: no event
	moveLeader(t, c, topic, 0)
	cl.ForceMetadataRefresh()
	at := func(epoch int32) func(cursorEvent) bool {
		return func(e cursorEvent) bool { return e.validated && e.epoch == epoch }
	}
	eventually(t, "a validation at leader epoch 1", func() bool { return count(both.snapshot(), at(1)) > 0 })
	moveLeader(t, c, topic, 0)
	cl.ForceMetadataRefresh()
	eventually(t, "a validation at leader epoch 2", func() bool { return count(both.snapshot(), at(2)) > 0 })
	producePartition(t, seeds, topic, 0, 2)
	expectOffsets(t, pollOffsets(t, cl, 2), 0, 1)

	events := both.snapshot()
	id := topicID(t, seeds, topic)
	expectPairs(t, events, id)
	if n := count(events, func(e cursorEvent) bool { return e.resolved }); n != 1 {
		t.Errorf("got %d resolutions, want only the first one: %+v", n, events)
	}
	if n := count(events, func(e cursorEvent) bool { return e.partition != 0 }); n != 0 {
		t.Errorf("got %d events for a partition that is not consumed: %+v", n, events)
	}
	if got, want := len(only.snapshot()), count(events, func(e cursorEvent) bool { return e.validated }); got != want {
		t.Errorf("the hook that implements only validation saw %d calls, want %d", got, want)
	}
}

// TestCursorValidatedHookWaitsForEpochAnswer covers a move after records were consumed: the hook reports the new
// leader epoch only once the leader answered the epoch question.
func TestCursorValidatedHookWaitsForEpochAnswer(t *testing.T) {
	t.Parallel()
	const topic = "cursor-hook-consumed"
	c, seeds := startCluster(t, topic, 1)
	producePartition(t, seeds, topic, 0, 2)
	leader := scriptEpochs(c)
	leader.holdAnswers(t)
	rec := new(cursorRecorder)
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.WithHooks(rec), fastMetadata(),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}))
	expectOffsets(t, pollOffsets(t, cl, 2), 0, 1)

	moveLeader(t, c, topic, 0)
	cl.ForceMetadataRefresh()
	leader.awaitAsked(t, 0, 1)
	time.Sleep(200 * time.Millisecond)
	if events := rec.snapshot(); len(events) != 2 {
		t.Errorf("the hook was called before the epoch was validated: %+v", events)
	}
	leader.release()
	eventually(t, "the validated position", func() bool { return len(rec.snapshot()) == 4 })
	events := rec.snapshot()
	expectPairs(t, events, topicID(t, seeds, topic))
	if events[2].epoch != 1 || events[3].offset != 2 || events[3].cause != nil {
		t.Errorf("got %+v, want leader epoch 1 and offset 2 without a cause", events[2:])
	}
}

// TestCursorValidatedHookWaitsForListedOffset covers a move while a rejected offset is being replaced. The position has
// an offset but no epoch, so there is nothing to validate, but the partition is not fetched at that offset any more.
func TestCursorValidatedHookWaitsForListedOffset(t *testing.T) {
	t.Parallel()
	const topic = "cursor-hook-out-of-range"
	c, seeds := startCluster(t, topic, 1)
	producePartition(t, seeds, topic, 0, 2)

	// Until it is told to answer, the leader keeps the load pending with a retryable error. The first list that asks
	// under leader epoch 1 comes after the client finished the move.
	var answer, moved atomic.Bool
	var asked atomic.Int32
	c.ControlKey(keyListOffsets, func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		if answer.Load() {
			return nil, nil, false
		}
		c.KeepControl()
		req := kreq.(*kmsg.ListOffsetsRequest)
		resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
		for _, rt := range req.Topics {
			st := kmsg.NewListOffsetsResponseTopic()
			st.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				sp := kmsg.NewListOffsetsResponseTopicPartition()
				sp.Partition, sp.ErrorCode = rp.Partition, kerr.LeaderNotAvailable.Code
				st.Partitions = append(st.Partitions, sp)
				if rp.CurrentLeaderEpoch == 1 {
					moved.Store(true)
				}
			}
			resp.Topics = append(resp.Topics, st)
		}
		asked.Add(1)
		return resp, nil, true
	})

	rec := new(cursorRecorder)
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.WithHooks(rec), fastMetadata(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(100)}}))
	eventually(t, "the offset to be out of range", func() bool { return asked.Load() > 0 })
	moveLeader(t, c, topic, 0)
	cl.ForceMetadataRefresh()
	eventually(t, "the client to move", moved.Load)
	if events := rec.snapshot(); len(events) != 2 || events[1].offset != 100 {
		t.Errorf("got %+v, want only the assigned offset before the new one is listed", events)
	}

	answer.Store(true)
	expectOffsets(t, pollOffsets(t, cl, 2), 0, 1)
	events := rec.snapshot()
	expectPairs(t, events, topicID(t, seeds, topic))
	if len(events) != 4 || events[2].epoch != 1 || events[3].offset != 0 {
		t.Errorf("got %+v, want the listed offset 0 validated at leader epoch 1 last", events)
	}
}

// TestCursorValidatedHookWaitsOnMoveToUnknownEpoch covers a consumed position that is being validated while the leader
// epoch becomes unknown. The move itself needs no validation then, but the one before it is still not answered.
func TestCursorValidatedHookWaitsOnMoveToUnknownEpoch(t *testing.T) {
	t.Parallel()
	const topic = "cursor-hook-unknown-epoch"
	c, seeds := startCluster(t, topic, 1)
	producePartition(t, seeds, topic, 0, 2)
	leader := scriptEpochs(c)
	rec := new(cursorRecorder)
	cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.WithHooks(rec), fastMetadata(), kgo.KeepOffsetOnUndefinedEpoch(),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}))
	expectOffsets(t, pollOffsets(t, cl, 2), 0, 1)
	leader.set(0, undefinedEnd) // keeps the validation pending
	moveLeader(t, c, topic, 0)
	cl.ForceMetadataRefresh()
	leader.awaitAsked(t, 0, 1)

	// From now on, metadata has no leader epoch. The client accepts that after it saw it a few times.
	meta := metadata(t, seeds, topic)
	meta.Topics[0].Partitions[0].LeaderEpoch = -1
	c.ControlKey(keyMetadata, func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		resp := *meta
		resp.SetVersion(req.GetVersion())
		return &resp, nil, true
	})
	cl.ForceMetadataRefresh()
	eventually(t, "a question without a leader epoch", func() bool {
		epoch, ok := leader.askedUnder(0)
		return ok && epoch == -1
	})
	if events := rec.snapshot(); len(events) != 2 {
		t.Errorf("the hook was called before the epoch was validated: %+v", events)
	}

	leader.set(0, healthyEnd)
	eventually(t, "the validated position", func() bool { return len(rec.snapshot()) >= 4 })
	events := rec.snapshot()
	expectPairs(t, events, meta.Topics[0].TopicID)
	if len(events) != 4 || events[2].epoch != -1 || events[3].offset != 2 || events[3].cause != nil {
		t.Errorf("got %+v, want an unknown leader epoch and offset 2 without a cause last", events)
	}
}

// TestCursorValidatedHookTopicID covers the topic ID: all zero if the client cannot learn it, and unchanged if the
// topic is recreated under the same name.
func TestCursorValidatedHookTopicID(t *testing.T) {
	t.Parallel()
	t.Run("no topic IDs", func(t *testing.T) {
		t.Parallel()
		const topic = "cursor-hook-no-id"
		_, seeds := startCluster(t, topic, 1)
		producePartition(t, seeds, topic, 0, 1)
		rec := new(cursorRecorder)
		cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.WithHooks(rec), kgo.MaxVersions(kversion.V2_7_0()),
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}))
		expectOffsets(t, pollOffsets(t, cl, 1), 0)
		expectPairs(t, rec.snapshot(), [16]byte{})
	})
	t.Run("recreated", func(t *testing.T) {
		t.Parallel()
		const topic = "cursor-hook-recreated"
		c, seeds := startCluster(t, topic, 1)
		oldID := topicID(t, seeds, topic)
		rec := new(cursorRecorder)
		cl := newClient(t, kgo.SeedBrokers(seeds...), kgo.WithHooks(rec), fastMetadata(),
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}))
		eventually(t, "the first resolution", func() bool { return len(rec.snapshot()) >= 2 })

		admin := newClient(t, kgo.SeedBrokers(seeds...))
		del := kmsg.NewPtrDeleteTopicsRequest()
		dt := kmsg.NewDeleteTopicsRequestTopic()
		dt.Topic = kmsg.StringPtr(topic)
		del.TopicNames, del.Topics = []string{topic}, append(del.Topics, dt)
		if _, err := del.RequestWith(context.Background(), admin); err != nil {
			t.Fatal(err)
		}
		create := kmsg.NewPtrCreateTopicsRequest()
		ct := kmsg.NewCreateTopicsRequestTopic()
		ct.Topic, ct.NumPartitions, ct.ReplicationFactor = topic, 1, 1
		create.Topics = append(create.Topics, ct)
		if _, err := create.RequestWith(context.Background(), admin); err != nil {
			t.Fatal(err)
		}
		if newID := topicID(t, seeds, topic); newID == oldID {
			t.Fatal("the recreated topic kept its ID, the test proves nothing")
		}
		moveLeader(t, c, topic, 0)
		cl.ForceMetadataRefresh()
		eventually(t, "a validation at leader epoch 1", func() bool {
			return count(rec.snapshot(), func(e cursorEvent) bool { return e.validated && e.epoch == 1 }) > 0
		})
		expectPairs(t, rec.snapshot(), oldID)
	})
}
