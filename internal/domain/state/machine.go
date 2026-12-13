// Package state holds Thresh's three lifecycles, build, job and
// environment, as pure transition tables (R2, docs/state-machines.md).
// Each machine maps a (state, event) pair to the next state and the
// effects the caller must carry out; it does no I/O, and the store
// persists what it decides.
package state

import (
	"fmt"
	"slices"
)

// ErrIllegalTransition is returned for an event a state doesn't accept.
// The caller drops it: stale and repeated events arrive this way.
type ErrIllegalTransition struct {
	Machine string
	State   string
	Event   string
}

func (e *ErrIllegalTransition) Error() string {
	return fmt.Sprintf("%s: illegal transition: event %q in state %q", e.Machine, e.Event, e.State)
}

// rule is one row of a transition table: event On moves any state in From
// to To, with Effects. An empty To keeps the state. A rule that Reopens
// may leave a terminal state; no other may.
type rule[S, E ~string] struct {
	From    []S
	On      E
	To      S
	Effects []Effect
	Reopens bool
}

// Machine is one lifecycle's transition table.
type Machine[S, E ~string] struct {
	name           string
	states         []S
	events         []E
	initial        S
	initialEffects []Effect
	terminal       []S
	rules          []rule[S, E]
	index          map[[2]string]rule[S, E]
	timers         map[[2]string]Timers
	reopening      map[string]bool
}

func newMachine[S, E ~string](name string, states []S, events []E, initial S, initialEffects []Effect, terminal []S, rules []rule[S, E]) *Machine[S, E] {
	m := &Machine[S, E]{
		name: name, states: states, events: events,
		initial: initial, initialEffects: initialEffects, terminal: terminal,
		rules: rules, index: map[[2]string]rule[S, E]{}, timers: map[[2]string]Timers{}, reopening: map[string]bool{},
	}
	seen := map[[2]string]string{}
	for _, r := range rules {
		if !slices.Contains(events, r.On) || (r.To != "" && !slices.Contains(states, r.To)) {
			panic(fmt.Sprintf("%s: rule %s uses an undeclared state or event", name, r.On))
		}
		for _, from := range r.From {
			if !slices.Contains(states, from) {
				panic(fmt.Sprintf("%s: rule %s from undeclared state %s", name, r.On, from))
			}
			if slices.Contains(terminal, from) && !r.Reopens {
				panic(fmt.Sprintf("%s: rule %s leaves terminal state %s", name, r.On, from))
			}
			if r.Reopens {
				if !slices.Contains(terminal, from) || r.To == "" || slices.Contains(terminal, r.To) {
					panic(fmt.Sprintf("%s: reopening rule %s must move terminal %s to a state that isn't", name, r.On, from))
				}
				m.reopening[string(r.On)] = true
			} else if m.reopening[string(r.On)] {
				panic(fmt.Sprintf("%s: event %s both reopens and doesn't", name, r.On))
			}
			k := [2]string{string(from), string(r.On)}
			if _, dup := m.index[k]; dup {
				panic(fmt.Sprintf("%s: two rules for %s in %s", name, r.On, from))
			}
			m.index[k] = r
			if r.To == "" || r.To == from {
				continue
			}
			move := [2]string{string(from), string(r.To)}
			t := timersOf(r.Effects)
			if prev, ok := seen[move]; ok && prev != fmt.Sprint(t) {
				panic(fmt.Sprintf("%s: events from %s to %s arm or disarm different deadlines", name, from, r.To))
			}
			seen[move] = fmt.Sprint(t)
			m.timers[move] = t
		}
	}
	m.hold()
	return m
}

// hold fills in each move's Entity and Held. may[s] is every kind an item
// in state s may hold armed: what creation arms, and what any move into s
// arms or carries in from its origin without disarming, until nothing
// more is added.
func (m *Machine[S, E]) hold() {
	entity := Entity(m.name)
	may := map[string]map[TimerKind]bool{}
	add := func(s string, k TimerKind) bool {
		if k.Entity() != entity || may[s][k] {
			return false
		}
		if may[s] == nil {
			may[s] = map[TimerKind]bool{}
		}
		may[s][k] = true
		return true
	}
	for _, k := range timersOf(m.initialEffects).Arm {
		add(string(m.initial), k)
	}
	for changed := true; changed; {
		changed = false
		for move, t := range m.timers {
			for k := range may[move[0]] {
				if !slices.Contains(t.Disarm, k) && add(move[1], k) {
					changed = true
				}
			}
			for _, k := range t.Arm {
				if add(move[1], k) {
					changed = true
				}
			}
		}
	}
	for move, t := range m.timers {
		t.Entity = entity
		for _, k := range TimerKinds() {
			if may[move[0]][k] && !slices.Contains(t.Arm, k) && !slices.Contains(t.Disarm, k) {
				t.Held = append(t.Held, k)
			}
		}
		m.timers[move] = t
	}
}

// Name is the machine's name: build, job or environment.
func (m *Machine[S, E]) Name() string { return m.name }

// States lists every state, in declaration order.
func (m *Machine[S, E]) States() []S { return slices.Clone(m.states) }

// Events lists every event, in declaration order.
func (m *Machine[S, E]) Events() []E { return slices.Clone(m.events) }

// Initial is the state an entity is created in, and the effects of
// creating it.
func (m *Machine[S, E]) Initial() (S, []Effect) { return m.initial, slices.Clone(m.initialEffects) }

// Terminal reports whether s is an ended state: one that accepts no event
// but a reopening one.
func (m *Machine[S, E]) Terminal(s S) bool { return slices.Contains(m.terminal, s) }

// Reopening reports whether e is an event that moves an ended entity back
// to a state that isn't terminal.
func (m *Machine[S, E]) Reopening(e E) bool { return m.reopening[string(e)] }

// Next is the state event e moves s to, and the effects of the move.
func (m *Machine[S, E]) Next(s S, e E) (S, []Effect, error) {
	r, ok := m.index[[2]string{string(s), string(e)}]
	if !ok {
		return s, nil, &ErrIllegalTransition{Machine: m.name, State: string(s), Event: string(e)}
	}
	if r.To == "" {
		return s, slices.Clone(r.Effects), nil
	}
	return r.To, slices.Clone(r.Effects), nil
}

// Apply applies e to cur. An accepted event yields the next state at the
// next version; a refused one leaves cur as it was.
func (m *Machine[S, E]) Apply(cur Versioned[S], e E) (Versioned[S], []Effect, error) {
	to, effects, err := m.Next(cur.State, e)
	if err != nil {
		return cur, nil, err
	}
	return Versioned[S]{State: to, Version: cur.Version.Next()}, effects, nil
}

// Create is a new entity in the initial state at the first version.
func (m *Machine[S, E]) Create() (Versioned[S], []Effect) {
	s, effects := m.Initial()
	return Versioned[S]{State: s, Version: First}, effects
}

// Transition is one edge of a machine, for rendering.
type Transition struct {
	From, To, Event string
	Effects         []Effect
}

// Description is a machine's whole table, for rendering.
type Description struct {
	Name           string
	Initial        string
	InitialEffects []Effect
	Terminal       []string
	Transitions    []Transition
}

// Describe returns the table in rule order.
func (m *Machine[S, E]) Describe() Description {
	d := Description{Name: m.name, Initial: string(m.initial), InitialEffects: slices.Clone(m.initialEffects)}
	for _, t := range m.terminal {
		d.Terminal = append(d.Terminal, string(t))
	}
	for _, r := range m.rules {
		for _, from := range r.From {
			to := r.To
			if to == "" {
				to = from
			}
			d.Transitions = append(d.Transitions, Transition{From: string(from), To: string(to), Event: string(r.On), Effects: slices.Clone(r.Effects)})
		}
	}
	return d
}

// Machines describes the three machines, in the order the document shows
// them.
func Machines() []Description {
	return []Description{Build.Describe(), Job.Describe(), Env.Describe()}
}
