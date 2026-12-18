package items

import (
	"fmt"
	"strings"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// The entities DecodeStream decodes: each is an entity's own item, whose
// sort key is its partition key's prefix, such as JOB#<id>/JOB.
const (
	EntityBuild       = "BUILD"
	EntityJob         = "JOB"
	EntityEnvironment = "ENV"
	EntityAgent       = "AGENT"
	EntityPipeline    = "PIPELINE"
	EntityQueue       = "QUEUE"
	EntityUpload      = "UPLOAD"
	// EntityCapacity is the global environment counter, whose in_use
	// says whether any environment is live.
	EntityCapacity = "CAPACITY"
	// EntityOrgConfig is the organization's configuration, which holds
	// the spending limit.
	EntityOrgConfig = "ORG"
	// EntityActivity is an activity shard, whose count decodes as an int
	// (docs/adr/0003-events-and-deadlines.md, "Reconciler").
	EntityActivity = "ACTIVITY"
)

// DecodeStream decodes a stream image of the item at pk and sk into its
// type, and names its entity. Any other item, such as a step or a counter,
// decodes to an empty entity and nil.
func DecodeStream(pk, sk string, image map[string]events.DynamoDBAttributeValue) (string, any, error) {
	if pk == GlobalCapacityKey.PK && sk == GlobalCapacityKey.SK {
		it, err := FromStream(image)
		if err != nil {
			return "", nil, err
		}
		g, err := Decode[struct {
			InUse int `dynamodbav:"in_use"`
			Limit int `dynamodbav:"limit"`
		}](it)
		return EntityCapacity, capacity.Global{InUse: g.InUse, Limit: g.Limit}, err
	}
	if pk == OrgConfigKey.PK && sk == OrgConfigKey.SK {
		it, err := FromStream(image)
		if err != nil {
			return "", nil, err
		}
		o, err := Decode[struct {
			Spending *int64        `dynamodbav:"spending_limit"`
			Version  state.Version `dynamodbav:"version"`
		}](it)
		return EntityOrgConfig, config.OrgConfig{SpendingMicros: o.Spending, Version: o.Version}, err
	}
	prefix, _, _ := strings.Cut(pk, "#")
	if prefix == EntityActivity && sk == "COUNTER" {
		it, err := FromStream(image)
		if err != nil {
			return "", nil, err
		}
		a, err := Decode[struct {
			Count int `dynamodbav:"count"`
		}](it)
		return EntityActivity, a.Count, err
	}
	if prefix != sk {
		return "", nil, nil
	}
	it, err := FromStream(image)
	if err != nil {
		return "", nil, err
	}
	var v any
	switch prefix {
	case EntityBuild:
		v, err = Decode[Build](it)
	case EntityJob:
		v, err = Decode[Job](it)
	case EntityEnvironment:
		v, err = Decode[Environment](it)
	case EntityAgent:
		v, err = Decode[Agent](it)
	case EntityPipeline:
		v, err = Decode[Pipeline](it)
	case EntityQueue:
		v, err = Decode[Queue](it)
	case EntityUpload:
		var u Upload
		if u, err = Decode[Upload](it); err == nil {
			v = u.view()
		}
	default:
		return "", nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	return prefix, v, nil
}

// FromStream converts a stream image into an item.
func FromStream(image map[string]events.DynamoDBAttributeValue) (store.Item, error) {
	it := make(store.Item, len(image))
	for name, v := range image {
		av, err := fromStream(v)
		if err != nil {
			return nil, fmt.Errorf("attribute %s: %w", name, err)
		}
		it[name] = av
	}
	return it, nil
}

func fromStream(v events.DynamoDBAttributeValue) (types.AttributeValue, error) {
	switch v.DataType() {
	case events.DataTypeString:
		return &types.AttributeValueMemberS{Value: v.String()}, nil
	case events.DataTypeNumber:
		return &types.AttributeValueMemberN{Value: v.Number()}, nil
	case events.DataTypeBinary:
		return &types.AttributeValueMemberB{Value: v.Binary()}, nil
	case events.DataTypeBoolean:
		return &types.AttributeValueMemberBOOL{Value: v.Boolean()}, nil
	case events.DataTypeNull:
		return &types.AttributeValueMemberNULL{Value: true}, nil
	case events.DataTypeStringSet:
		return &types.AttributeValueMemberSS{Value: v.StringSet()}, nil
	case events.DataTypeNumberSet:
		return &types.AttributeValueMemberNS{Value: v.NumberSet()}, nil
	case events.DataTypeBinarySet:
		return &types.AttributeValueMemberBS{Value: v.BinarySet()}, nil
	case events.DataTypeList:
		list := v.List()
		out := make([]types.AttributeValue, len(list))
		for i, e := range list {
			av, err := fromStream(e)
			if err != nil {
				return nil, err
			}
			out[i] = av
		}
		return &types.AttributeValueMemberL{Value: out}, nil
	case events.DataTypeMap:
		m, err := FromStream(v.Map())
		if err != nil {
			return nil, err
		}
		return &types.AttributeValueMemberM{Value: m}, nil
	}
	return nil, fmt.Errorf("unknown stream attribute type %d", v.DataType())
}

// View converts a value DecodeStream returned into the view the reactor's
// handlers take: a Job or an Environment becomes the provisioner's view,
// a Queue the configuration's, a Build the build's, and anything else is
// returned as it is. An Environment whose view can't be read
// (ProvisionEnv) is an error.
func View(v any) (any, error) {
	switch v := v.(type) {
	case Job:
		return ProvisionJob(v), nil
	case Environment:
		return ProvisionEnv(v)
	case Queue:
		return v.domain(), nil
	case Build:
		return build.View{ID: v.ID, PipelineID: v.PipelineID, State: v.State, Version: v.Version, Cancel: build.Cancel{Reason: v.CancelReason, Actor: v.CanceledBy}, ParentJob: v.TriggeredFromJob, Source: v.Source, Commit: v.Commit, Branch: v.Branch, Number: v.Number}, nil
	default:
		return v, nil
	}
}
