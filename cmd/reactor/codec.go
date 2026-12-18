package main

import (
	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/store/items"
)

// codec gives the reactor the store's stream decoding, as the views its
// handlers take.
type codec struct{}

func (codec) Decode(key reactor.Key, image map[string]events.DynamoDBAttributeValue) (reactor.Entity, any, error) {
	entity, v, err := items.DecodeStream(key.PK, key.SK, image)
	if err != nil {
		return reactor.Entity(entity), nil, err
	}
	view, err := items.View(v)
	return reactor.Entity(entity), view, err
}
