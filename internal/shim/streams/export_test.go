package streams

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

// Deliver delivers one batch from shardID, as a lane does.
func (s *Shim) Deliver(ctx context.Context, shardID string, batch []types.Record) {
	s.deliver(ctx, shardID, batch)
}

// SetNow replaces the shim's clock.
func (s *Shim) SetNow(now func() time.Time) { s.now = now }
