package items

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/store"
)

// The sort key prefixes of a build's annotations and of the parts of
// their bodies past the first. Neither prefix starts the other, so a
// range over annotations reads no parts.
const (
	annotationPrefix     = "ANNOTATION#"
	annotationPartPrefix = "ANNOTATIONPART#"
)

// AnnotationPartSize is the most bytes of a body one item holds, which
// keeps each item under DynamoDB's 400 KB. A body of annotation.MaxBody
// takes four items, all written in one transaction.
const AnnotationPartSize = 256 << 10

// Annotation is a build's annotation, holding the first part of its body;
// the rest are AnnotationPart items. The body is binary, so a part may end
// inside a character.
type Annotation struct {
	BuildID   string `dynamodbav:"build_id"`
	JobID     string `dynamodbav:"job_id,omitempty"`
	Context   string `dynamodbav:"context"`
	Style     string `dynamodbav:"style,omitempty"`
	Priority  int    `dynamodbav:"priority"`
	Body      []byte `dynamodbav:"body,omitempty"`
	Size      int    `dynamodbav:"size"`
	CreatedAt string `dynamodbav:"created_at"`
	UpdatedAt string `dynamodbav:"updated_at"`
	Version   uint64 `dynamodbav:"version"`
}

// annotationRest is what follows an annotation's prefix in its sort key:
// its scope, its job for a job-scoped one, then its context, which may
// hold anything and so comes last.
func annotationRest(k annotation.Key) string {
	if k.JobID == "" {
		return "build#" + k.Context
	}
	return "job#" + k.JobID + "#" + k.Context
}

// AnnotationKey is the item key of the annotation k names.
func AnnotationKey(k annotation.Key) store.Key {
	return store.Key{PK: "BUILD#" + k.BuildID, SK: annotationPrefix + annotationRest(k)}
}

// AnnotationPartKey is the item key of part n, from 1, of the body of the
// annotation k names. The part number comes before the rest of the key,
// so no context can make one part's key another's.
func AnnotationPartKey(k annotation.Key, n int) store.Key {
	return store.Key{PK: "BUILD#" + k.BuildID, SK: annotationPartPrefix + strconv.Itoa(n) + "#" + annotationRest(k)}
}

// Key implements Keyed.
func (a Annotation) Key() store.Key {
	return AnnotationKey(annotation.Key{BuildID: a.BuildID, JobID: a.JobID, Context: a.Context})
}

// AnnotationPart is one part, past the first, of an annotation's body.
type AnnotationPart struct {
	BuildID string `dynamodbav:"build_id"`
	JobID   string `dynamodbav:"job_id,omitempty"`
	Context string `dynamodbav:"context"`
	Part    int    `dynamodbav:"part"`
	Body    []byte `dynamodbav:"body"`
}

// Key implements Keyed.
func (p AnnotationPart) Key() store.Key {
	return AnnotationPartKey(annotation.Key{BuildID: p.BuildID, JobID: p.JobID, Context: p.Context}, p.Part)
}

// parts is how many items a body of size bytes takes: at least one.
func parts(size int) int { return max(1, (size+AnnotationPartSize-1)/AnnotationPartSize) }

// Annotations implements annotation.Store on the table.
type Annotations struct {
	Table *store.Table
}

var _ annotation.Store = Annotations{}

// annGet reads the item at key into a T, strongly consistent, wrapping
// annotation.ErrNotFound when there is none.
func annGet[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	var zero T
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		return zero, fmt.Errorf("items: %s: %w", key, annotation.ErrNotFound)
	}
	if err != nil {
		return zero, err
	}
	return Decode[T](it)
}

// Job implements annotation.Store.
func (s Annotations) Job(ctx context.Context, id string) (annotation.Job, error) {
	j, err := annGet[Job](ctx, s.Table, JobKey(id))
	return annotation.Job{ID: j.ID, BuildID: j.BuildID}, err
}

// EnvJob implements annotation.Store.
func (s Annotations) EnvJob(ctx context.Context, envID string) (string, error) {
	e, err := annGet[Environment](ctx, s.Table, EnvironmentKey(envID))
	if err != nil {
		return "", err
	}
	if e.JobID == "" {
		return "", fmt.Errorf("items: environment %s holds no job: %w", envID, annotation.ErrNotFound)
	}
	return e.JobID, nil
}

// Get implements annotation.Store.
func (s Annotations) Get(ctx context.Context, k annotation.Key) (annotation.Annotation, error) {
	a, err := annGet[Annotation](ctx, s.Table, AnnotationKey(k))
	if err != nil {
		return annotation.Annotation{}, err
	}
	as, err := s.assemble(ctx, []Annotation{a})
	if err != nil {
		return annotation.Annotation{}, err
	}
	return as[0], nil
}

// List implements annotation.Store.
func (s Annotations) List(ctx context.Context, buildID string) ([]annotation.Annotation, error) {
	its, err := s.Table.Range(ctx, BuildKey(buildID).PK, annotationPrefix)
	if err != nil {
		return nil, err
	}
	heads := make([]Annotation, len(its))
	for i, it := range its {
		if heads[i], err = Decode[Annotation](it); err != nil {
			return nil, err
		}
	}
	return s.assemble(ctx, heads)
}

// assemble reads the parts of heads' bodies past the first, strongly
// consistent, and returns the annotations whole. A part missing, or a
// body of another length than its head says, is a write that changed the
// body after the head was read: ErrConflict. A part rewritten to the same
// length in between isn't caught here; a write conditioned on the head's
// version then fails, and a read shows the mixed body.
func (s Annotations) assemble(ctx context.Context, heads []Annotation) ([]annotation.Annotation, error) {
	var keys []store.Key
	for _, h := range heads {
		for n := 1; n < parts(h.Size); n++ {
			keys = append(keys, AnnotationPartKey(annotation.Key{BuildID: h.BuildID, JobID: h.JobID, Context: h.Context}, n))
		}
	}
	rest := map[store.Key][]byte{}
	if len(keys) > 0 {
		its, err := s.Table.GetMany(ctx, keys, true)
		if err != nil {
			return nil, err
		}
		for _, it := range its {
			p, err := Decode[AnnotationPart](it)
			if err != nil {
				return nil, err
			}
			rest[p.Key()] = p.Body
		}
	}
	out := make([]annotation.Annotation, len(heads))
	for i, h := range heads {
		k := annotation.Key{BuildID: h.BuildID, JobID: h.JobID, Context: h.Context}
		body := append([]byte(nil), h.Body...)
		for n := 1; n < parts(h.Size); n++ {
			p, ok := rest[AnnotationPartKey(k, n)]
			if !ok {
				return nil, fmt.Errorf("items: annotation %s has no part %d: %w", AnnotationKey(k), n, annotation.ErrConflict)
			}
			body = append(body, p...)
		}
		if len(body) != h.Size {
			return nil, fmt.Errorf("items: annotation %s has %d bytes of body, want %d: %w", AnnotationKey(k), len(body), h.Size, annotation.ErrConflict)
		}
		created, err := parseTime(h.CreatedAt)
		if err != nil {
			return nil, err
		}
		updated, err := parseTime(h.UpdatedAt)
		if err != nil {
			return nil, err
		}
		out[i] = annotation.Annotation{
			Key: k, Style: annotation.Style(h.Style), Priority: h.Priority, Body: string(body),
			CreatedAt: created, UpdatedAt: updated, Version: h.Version,
		}
	}
	return out, nil
}

// Put implements annotation.Store: the annotation and every part of its
// body in one transaction, conditioned on the version prev has, which
// deletes the parts of prev's body that next's doesn't take.
func (s Annotations) Put(ctx context.Context, next, prev annotation.Annotation) error {
	body := []byte(next.Body)
	n := parts(len(body))
	head := Annotation{
		BuildID: next.BuildID, JobID: next.JobID, Context: next.Context, Style: string(next.Style), Priority: next.Priority,
		Body: body[:min(len(body), AnnotationPartSize)], Size: len(body),
		CreatedAt: Time(next.CreatedAt), UpdatedAt: Time(next.UpdatedAt), Version: next.Version,
	}
	it, err := Encode(head)
	if err != nil {
		return err
	}
	tx := new(store.Tx).Put(it, s.at(prev))
	for p := 1; p < n; p++ {
		it, err := Encode(AnnotationPart{
			BuildID: next.BuildID, JobID: next.JobID, Context: next.Context, Part: p,
			Body: body[p*AnnotationPartSize : min(len(body), (p+1)*AnnotationPartSize)],
		})
		if err != nil {
			return err
		}
		tx.Put(it, expression.ConditionBuilder{})
	}
	if prev.Version != 0 {
		for p := n; p < parts(len(prev.Body)); p++ {
			tx.Delete(AnnotationPartKey(prev.Key, p), expression.ConditionBuilder{})
		}
	}
	return s.write(ctx, tx, prev.Key)
}

// Delete implements annotation.Store: the annotation and every part of its
// body in one transaction, conditioned on the version prev has.
func (s Annotations) Delete(ctx context.Context, prev annotation.Annotation) error {
	tx := new(store.Tx).Delete(AnnotationKey(prev.Key), s.at(prev))
	for p := 1; p < parts(len(prev.Body)); p++ {
		tx.Delete(AnnotationPartKey(prev.Key, p), expression.ConditionBuilder{})
	}
	return s.write(ctx, tx, prev.Key)
}

// at is the condition that the stored annotation is prev: none when prev
// has Version 0.
func (Annotations) at(prev annotation.Annotation) expression.ConditionBuilder {
	if prev.Version == 0 {
		return expression.AttributeNotExists(expression.Name("pk"))
	}
	return expression.Name("version").Equal(expression.Value(prev.Version))
}

// write sends tx, reporting a lost condition or a conflict with another
// transaction as annotation.ErrConflict.
func (s Annotations) write(ctx context.Context, tx *store.Tx, k annotation.Key) error {
	err := s.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && (txErr.Retryable() || txErr.Code == store.CodeConditionalCheckFailed) {
		return fmt.Errorf("items: annotation %s: %w: %w", AnnotationKey(k), annotation.ErrConflict, err)
	}
	return err
}
