package local

import (
	"fmt"
	"strconv"
	"time"

	"github.com/moby/moby/api/types/events"
	"github.com/moby/moby/client"

	"github.com/steading-ai/thresh/internal/exec"
)

// noteKind is something that happened to an environment, from the runtime's
// event stream or from the backend itself.
type noteKind int

const (
	// From the runtime's event stream.
	noteCreated noteKind = iota
	noteStarted
	noteHealthy
	noteDied
	noteOOM
	noteDestroyed
	// From the backend: the launch ended, one way or another.
	noteCreateFailed
	noteStartFailed
	noteStartDone
	// From Terminate: there was no container left to remove.
	noteGone
)

type note struct {
	kind   noteKind
	id     string
	code   int
	reason string
	at     time.Time
}

// post hands a note to the event loop, unless the backend is closing.
func (b *Backend) post(n note) {
	if n.at.IsZero() {
		n.at = b.cfg.Now()
	}
	select {
	case b.notes <- n:
	case <-b.ctx.Done():
	}
}

// watch follows the runtime's events for this deployment's containers and
// posts them as notes. When the stream breaks it resubscribes from the last
// event it saw, so the runtime replays what it missed.
func (b *Backend) watch(since time.Time, subscribed chan<- struct{}) {
	defer b.wg.Done()
	filters := make(client.Filters).Add("type", string(events.ContainerEventType)).Add("label", LabelRunID+"="+b.cfg.RunID)
	first := true
	for b.ctx.Err() == nil {
		res := b.cli.Events(b.ctx, client.EventsListOptions{Since: timestamp(since), Filters: filters})
		if first {
			close(subscribed)
			first = false
		}
		for done := false; !done; {
			select {
			case m := <-res.Messages:
				if t := time.Unix(0, m.TimeNano); t.After(since) {
					since = t
				}
				if n, ok := translate(m); ok {
					b.post(n)
				}
			case err := <-res.Err:
				if b.ctx.Err() != nil {
					return
				}
				b.log.Warn("container event stream broke; resubscribing", "error", err)
				done = true
			case <-b.ctx.Done():
				return
			}
		}
		select {
		case <-time.After(time.Second):
		case <-b.ctx.Done():
		}
	}
}

// timestamp formats t as the runtime's since filter takes it.
func timestamp(t time.Time) string {
	return fmt.Sprintf("%d.%09d", t.Unix(), t.Nanosecond())
}

// translate turns a runtime event into a note.
func translate(m events.Message) (note, bool) {
	id := m.Actor.Attributes[LabelEnvID]
	if id == "" {
		return note{}, false
	}
	n := note{id: id, at: time.Unix(0, m.TimeNano)}
	switch m.Action {
	case events.ActionCreate:
		n.kind = noteCreated
	case events.ActionStart:
		n.kind = noteStarted
	case events.ActionHealthStatusHealthy:
		n.kind = noteHealthy
	case events.ActionDie:
		n.kind = noteDied
		code, err := strconv.Atoi(m.Actor.Attributes["exitCode"])
		if err != nil {
			code = -1
		}
		n.code = code
	case events.ActionOOM:
		n.kind = noteOOM
	case events.ActionDestroy:
		n.kind = noteDestroyed
	default:
		return note{}, false
	}
	return n, true
}

// loop turns notes into contract events, one at a time, so every
// environment's events reach the sink in a legal order whichever of the
// runtime and the backend noticed first.
func (b *Backend) loop() {
	defer b.wg.Done()
	for {
		select {
		case n := <-b.notes:
			for _, e := range b.apply(n) {
				b.log.Info("environment event", "env_id", e.EnvID, "event", string(e.Kind), "code", e.Code, "reason", e.Reason)
				b.sink.Emit(e)
			}
		case <-b.ctx.Done():
			return
		}
	}
}

// apply updates an environment's event state for a note and returns the
// events it causes.
func (b *Backend) apply(n note) []exec.Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.envs[n.id]
	if s == nil {
		if n.kind == noteGone || n.kind == noteCreateFailed || n.kind == noteStartFailed || n.kind == noteStartDone {
			return nil
		}
		// A container of this deployment the backend didn't start, such
		// as one an earlier backend left.
		s = &env{id: n.id}
		b.envs[n.id] = s
	}
	if s.terminated {
		return nil
	}
	ev := func(k exec.EventKind) exec.Event { return exec.Event{EnvID: s.id, Kind: k, At: n.at} }
	ready := b.cfg.Ready == nil
	var out []exec.Event

	switch n.kind {
	case noteCreated:
		if s.launched {
			break
		}
		s.launched = true
		e := ev(exec.Launched)
		e.Ref = ContainerName(s.id)
		out = append(out, e)
		if s.pendingFail != "" && !s.ended {
			e := ev(exec.Failed)
			e.Reason = s.pendingFail
			out = append(out, e)
			s.ended = true
		}
	case noteStarted:
		s.started = true
		if ready && s.launched && !s.running && !s.ended && !s.terminating {
			s.running = true
			out = append(out, ev(exec.Running))
		}
	case noteHealthy:
		if !ready && s.launched && !s.running && !s.ended && !s.terminating {
			s.running = true
			out = append(out, ev(exec.Running))
		}
	case noteOOM:
		s.oom = true
	case noteDied:
		if s.ended || s.terminating {
			break
		}
		if s.launching && !s.started {
			// The start may yet fail; the launch's outcome decides.
			code := n.code
			s.pendingExit = &code
			break
		}
		out = append(out, b.exited(s, ev, n.code))
	case noteStartDone:
		if s.pendingExit != nil && !s.ended && !s.terminating {
			out = append(out, b.exited(s, ev, *s.pendingExit))
		}
		s.pendingExit = nil
	case noteStartFailed:
		s.pendingExit = nil
		if s.ended || s.terminating {
			break
		}
		if !s.launched {
			// The container exists, so its launched comes first.
			s.pendingFail = n.reason
			break
		}
		e := ev(exec.Failed)
		e.Reason = n.reason
		out = append(out, e)
		s.ended = true
	case noteCreateFailed:
		if s.terminating {
			s.terminated = true
			out = append(out, ev(exec.Terminated))
			break
		}
		e := ev(exec.Failed)
		e.Reason = n.reason
		out = append(out, e)
		s.ended = true
	case noteDestroyed:
		if s.terminating {
			s.terminated = true
			out = append(out, ev(exec.Terminated))
			break
		}
		if !s.ended {
			e := ev(exec.Lost)
			e.Reason = "the container was removed outside Thresh"
			out = append(out, e)
			s.ended = true
		}
	case noteGone:
		if s.terminating {
			s.terminated = true
			out = append(out, ev(exec.Terminated))
		}
	}
	return out
}

func (b *Backend) exited(s *env, ev func(exec.EventKind) exec.Event, code int) exec.Event {
	e := ev(exec.Exited)
	e.Code = code
	if s.oom {
		e.Reason = "out of memory"
	}
	s.ended = true
	return e
}
