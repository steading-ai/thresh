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
	"time"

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
	// EntityUpload is a pipeline upload.
	EntityUpload Entity = "UPLOAD"
	// EntityCapacity is the global environment counter.
	EntityCapacity Entity = "CAPACITY"
	// EntityOrgConfig is the organization's configuration.
	EntityOrgConfig Entity = "ORG"
	// EntityActivity is a counter shard of the builds and environments
	// that haven't ended.
	EntityActivity Entity = "ACTIVITY"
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
	// At is when the write was made, to the second.
	At time.Time
	// OldVersion and NewVersion are the entity's version before and after
	// the write; zero for an absent image or an unknown entity.
	OldVersion, NewVersion state.Version
	// Old and New are the images decoded by the Codec; nil when the image
	// is absent (an insert has no Old, a removal no New) or the entity is
	// unknown.
	Old, New any
	// OldDeadlines and NewDeadlines are each image's deadlines, by kind
	// (docs/adr/0003-events-and-deadlines.md "Deadlines are data"); nil
	// for an absent image or one with none.
	OldDeadlines, NewDeadlines map[state.TimerKind]state.Deadline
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
	c := Change{Sequence: sr.SequenceNumber, At: sr.ApproximateCreationDateTime.Time}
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
		image     map[string]events.DynamoDBAttributeValue
		into      *any
		version   *state.Version
		deadlines *map[state.TimerKind]state.Deadline
		name      string
	}{
		{sr.OldImage, &c.Old, &c.OldVersion, &c.OldDeadlines, "old"},
		{sr.NewImage, &c.New, &c.NewVersion, &c.NewDeadlines, "new"},
	} {
		if len(side.image) == 0 {
			continue
		}
		if *side.deadlines, err = deadlines(side.image); err != nil {
			return c, fmt.Errorf("%s/%s %s image: %w", pk, sk, side.name, err)
		}
		entity, v, err := codec.Decode(c.Key, side.image)
		if err != nil {
			return c, fmt.Errorf("%s/%s %s image: %w", pk, sk, side.name, err)
		}
		if entity == "" {
			continue
		}
		if entity != EntityCapacity && entity != EntityActivity {
			// A counter is no state machine, and carries no version.
			if *side.version, err = version(side.image); err != nil {
				return c, fmt.Errorf("%s/%s %s image: %w", pk, sk, side.name, err)
			}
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

// deadlines reads an image's deadline.<kind>.epoch and .due attributes.
func deadlines(image map[string]events.DynamoDBAttributeValue) (map[state.TimerKind]state.Deadline, error) {
	var out map[state.TimerKind]state.Deadline
	for _, k := range state.TimerKinds() {
		var d state.Deadline
		if v, ok := image[k.EpochAttribute()]; ok {
			if v.DataType() != events.DataTypeNumber {
				return nil, fmt.Errorf("%s is not a number", k.EpochAttribute())
			}
			n, err := strconv.ParseInt(v.Number(), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", k.EpochAttribute(), err)
			}
			d.Epoch = n
		}
		if v, ok := image[k.DueAttribute()]; ok {
			if v.DataType() != events.DataTypeString {
				return nil, fmt.Errorf("%s is not a string", k.DueAttribute())
			}
			t, err := time.Parse(state.DueLayout, v.String())
			if err != nil {
				return nil, fmt.Errorf("%s: %w", k.DueAttribute(), err)
			}
			d.Due = t
		}
		if d == (state.Deadline{}) {
			continue
		}
		if out == nil {
			out = map[state.TimerKind]state.Deadline{}
		}
		out[k] = d
	}
	return out, nil
}
