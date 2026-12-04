// Package reactor turns the table's stream records into typed changes and
// dispatches them to the handlers registered for them
// (docs/adr/0003-events-and-deadlines.md, "Reactor"). It decodes and
// dispatches only: what a change means is decided by the handlers, which
// call internal/domain use cases.
package reactor

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Entity names the kind of item a change is to, such as EntityJob.
type Entity string

// The entities a Codec decodes. A record of any other item decodes with no
// entity, and no handler sees it.
const (
	EntityBuild       Entity = "BUILD"
	EntityJob         Entity = "JOB"
	EntityEnvironment Entity = "ENV"
	EntityAgent       Entity = "AGENT"
	EntityPipeline    Entity = "PIPELINE"
	EntityQueue       Entity = "QUEUE"
)

// Key is an item's primary key.
type Key struct {
	PK, SK string
}

// Change is one stream record: an item's images before and after one
// write, decoded.
type Change struct {
	// Entity is the item's kind; empty for an item no Codec decodes.
	Entity Entity
	Key    Key
	// Sequence is the record's sequence number, which orders the records
	// of one item.
	Sequence string
	// OldVersion and NewVersion are the entity's version before and after
	// the write; zero for an absent image or an unknown entity.
	OldVersion, NewVersion state.Version
	// Old and New are the images decoded by the Codec; nil when the image
	// is absent (an insert has no Old, a removal no New) or the entity is
	// unknown.
	Old, New any
}

// Codec decodes an item's image into its typed form. internal/store
// provides the codec for the table's items.
type Codec interface {
	// Decode returns the entity the key names and the image decoded into
	// its type, or an empty entity and nil for an item it doesn't decode.
	Decode(key Key, image map[string]events.DynamoDBAttributeValue) (Entity, any, error)
}

// Decode turns a NEW_AND_OLD_IMAGES stream record into a Change.
func Decode(r events.DynamoDBEventRecord, codec Codec) (Change, error) {
	sr := r.Change
	c := Change{Sequence: sr.SequenceNumber}
	pk, err := stringAttr(sr.Keys, "pk")
	if err != nil {
		return c, err
	}
	sk, err := stringAttr(sr.Keys, "sk")
	if err != nil {
		return c, err
	}
	c.Key = Key{PK: pk, SK: sk}
	if len(sr.OldImage) == 0 && len(sr.NewImage) == 0 {
		return c, fmt.Errorf("%s/%s: record has no image; the stream view must be NEW_AND_OLD_IMAGES", pk, sk)
	}
	for _, side := range []struct {
		image   map[string]events.DynamoDBAttributeValue
		into    *any
		version *state.Version
		name    string
	}{{sr.OldImage, &c.Old, &c.OldVersion, "old"}, {sr.NewImage, &c.New, &c.NewVersion, "new"}} {
		if len(side.image) == 0 {
			continue
		}
		entity, v, err := codec.Decode(c.Key, side.image)
		if err != nil {
			return c, fmt.Errorf("%s/%s %s image: %w", pk, sk, side.name, err)
		}
		if entity == "" {
			continue
		}
		if *side.version, err = version(side.image); err != nil {
			return c, fmt.Errorf("%s/%s %s image: %w", pk, sk, side.name, err)
		}
		c.Entity, *side.into = entity, v
	}
	return c, nil
}

func stringAttr(m map[string]events.DynamoDBAttributeValue, name string) (string, error) {
	v, ok := m[name]
	if !ok || v.DataType() != events.DataTypeString {
		return "", fmt.Errorf("record key has no string %s", name)
	}
	return v.String(), nil
}

// version reads an entity image's version attribute, which every entity
// carries.
func version(image map[string]events.DynamoDBAttributeValue) (state.Version, error) {
	v, ok := image["version"]
	if !ok {
		return 0, errors.New("entity has no version")
	}
	if v.DataType() != events.DataTypeNumber {
		return 0, errors.New("version is not a number")
	}
	n, err := strconv.ParseUint(v.Number(), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("version %q: %w", v.Number(), err)
	}
	return state.Version(n), nil
}
