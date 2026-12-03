package state

// Version counts the accepted events of one entity. The store writes an
// entity only if its stored version is the one the change was computed
// from, and the reactor uses it to recognise an event it has already
// handled.
type Version uint64

// First is the version of a newly created entity.
const First Version = 1

// Next is the version after v.
func (v Version) Next() Version { return v + 1 }

// Versioned is a state with the version it was reached at.
type Versioned[S any] struct {
	State   S
	Version Version
}
