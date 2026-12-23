package jetstream

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats/config"
)

func TestSchedule(t *testing.T) {
	for n, want := range map[uint64]time.Duration{0: 1, 1: 1, 2: 2, 3: 4, 4: 5, 1 << 40: 5} {
		if got := schedule(time.Second, 5*time.Second, n); got != want*time.Second {
			t.Errorf("schedule(%d) = %v", n, got)
		}
	}
	c := jetstream.ConsumerConfig{AckWait: 9, BackOff: []time.Duration{1, 2}}
	if ackWait(c, 1) != 1 || ackWait(c, 2) != 2 || ackWait(c, 7) != 2 || ackWait(jetstream.ConsumerConfig{AckWait: 9}, 3) != 9 {
		t.Error("ackWait must follow the server's BackOff rules")
	}
}

func TestDefaultsAreValid(t *testing.T) {
	d := ConsumerDescriptor{Stream: "S", Durable: "d", FilterSubjects: []string{"a"}}
	spec, w, err := d.Effective(config.Consumer{})
	if err != nil {
		t.Fatal(err)
	}
	if spec.AckWait != nil || spec.MaxDeliver != nil {
		t.Error("defaults must not be declared as explicit values")
	}
	if c := spec.Config(); c.MaxDeliver != -1 || c.AckWait != config.DefaultAckWait || w.Concurrency != config.DefaultWorkerConcurrency {
		t.Errorf("defaults: %+v %+v", c, w)
	}
	// An explicit zero is a value, and an invalid one.
	if _, _, err := d.Effective(config.Consumer{MaxDeliver: new(0)}); err == nil {
		t.Error("max_deliver 0 was accepted")
	}
}
