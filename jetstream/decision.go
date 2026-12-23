package jetstream

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/reisei231/protonats/topology"
)

// Decision records that a message has to go to the dead-letter stream. It is
// saved before the transfer, so that after a crash or an outage the handler is
// not run again and the original reason is kept.
type Decision struct {
	Reason     string    `json:"reason"`
	Error      string    `json:"error,omitempty"`
	Deliveries uint64    `json:"deliveries"`
	Time       time.Time `json:"time"`
}

// DecisionStore keeps decisions between deliveries. Load returns nil without an
// error when there is no decision.
type DecisionStore interface {
	Save(ctx context.Context, key string, d Decision) error
	Load(ctx context.Context, key string) (*Decision, error)
	Delete(ctx context.Context, key string) error
}

// DefaultDecisionBucket is the key-value bucket used unless another store or
// bucket is configured. Entries are deleted after the transfer; the TTL removes
// those left over by a crash.
func DefaultDecisionBucket() topology.BucketSpec {
	return topology.BucketSpec{Name: "PROTONATS_DLQ", TTL: 7 * 24 * time.Hour, Replicas: 1}
}

type kvStore struct{ kv jetstream.KeyValue }

func (s kvStore) Save(ctx context.Context, key string, d Decision) error {
	b, err := json.Marshal(d)
	if err != nil {
		return err
	}
	_, err = s.kv.Put(ctx, key, b)
	return err
}

func (s kvStore) Load(ctx context.Context, key string) (*Decision, error) {
	e, err := s.kv.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var d Decision
	if err := json.Unmarshal(e.Value(), &d); err != nil {
		return nil, fmt.Errorf("decode decision: %w", err)
	}
	return &d, nil
}

func (s kvStore) Delete(ctx context.Context, key string) error { return s.kv.Delete(ctx, key) }

// messageKey identifies a message for one consumer. The timestamp tells apart
// messages of a stream that was recreated and reuses sequence numbers.
func messageKey(stream, durable string, m *jetstream.MsgMetadata) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%d\x00%d", stream, durable, m.Sequence.Stream, m.Timestamp.UnixNano()))
	return hex.EncodeToString(sum[:16])
}
