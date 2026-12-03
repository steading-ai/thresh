package edge

import (
	"encoding/json"
	"net/http"
)

// Error is an edge error response: a status and a JSON body whose message
// the agent puts in its error text (docs/specs/001-transport-and-conventions.md).
type Error struct {
	Status  int
	Message string
}

// The messages the router answers with. None may end in a suffix the
// agent retries on (docs/specs/006-job-acquisition.md "Retry"); Messages
// lists them for the spec that checks.
const (
	MsgNotFound          = "not found"
	MsgNoCredential      = "Authorization header must carry a token"
	MsgWrongCredential   = "this credential kind can't call this operation"
	MsgInvalidCredential = "credential is invalid, expired or revoked"
	MsgTooLarge          = "request body is larger than allowed"
	MsgBadEncoding       = "request body isn't valid gzip"
	MsgUnreadable        = "request body couldn't be read"
	MsgEncoding          = "request body encoding must be gzip or identity"
	MsgInternal          = "internal error"
)

// Messages lists every message constant the router answers with.
var Messages = []string{
	MsgNotFound, MsgNoCredential, MsgWrongCredential, MsgInvalidCredential,
	MsgTooLarge, MsgBadEncoding, MsgUnreadable, MsgEncoding, MsgInternal,
}

// Write answers e as JSON.
func (e *Error) Write(w http.ResponseWriter) {
	WriteError(w, e.Status, e.Message)
}

// WriteError answers status with a JSON body carrying message.
func WriteError(w http.ResponseWriter, status int, message string) {
	body, _ := json.Marshal(struct {
		Message string `json:"message"`
	}{message})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
