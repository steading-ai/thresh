package timers

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"time"
)

// apiError is an error in Scheduler's REST-JSON form: the status, the
// type in X-Amzn-ErrorType, and the message.
type apiError struct {
	status int
	typ    string
	msg    string
}

func (e *apiError) Error() string { return e.typ + ": " + e.msg }

func validation(format string, args ...any) error {
	return &apiError{http.StatusBadRequest, "ValidationException", fmt.Sprintf(format, args...)}
}

func conflict(name string) error {
	return &apiError{http.StatusConflict, "ConflictException", fmt.Sprintf("Schedule %s already exists.", name)}
}

func notFound(name string) error {
	return &apiError{http.StatusNotFound, "ResourceNotFoundException", fmt.Sprintf("Schedule %s does not exist.", name)}
}

// input is CreateSchedule's and UpdateSchedule's body.
type input struct {
	ScheduleExpression         string
	ScheduleExpressionTimezone string
	Description                string
	State                      string
	ActionAfterCompletion      string
	FlexibleTimeWindow         *FlexibleTimeWindow
	Target                     *Target
	GroupName                  string
	ClientToken                string
	StartDate, EndDate         *float64
	KmsKeyArn                  string
}

// Handler serves the Scheduler API.
func (s *Shim) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /schedules/{name}", s.serve(s.create))
	mux.HandleFunc("PUT /schedules/{name}", s.serve(s.update))
	mux.HandleFunc("DELETE /schedules/{name}", s.serve(s.delete))
	mux.HandleFunc("GET /schedules/{name}", s.serve(s.get))
	mux.HandleFunc("/schedules/{name}", func(w http.ResponseWriter, r *http.Request) {
		s.write(w, nil, &apiError{http.StatusMethodNotAllowed, "UnknownOperationException", fmt.Sprintf("the shim doesn't serve %s on a schedule", r.Method)})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		s.write(w, nil, &apiError{http.StatusNotFound, "UnknownOperationException", fmt.Sprintf("the shim doesn't serve %s %s", r.Method, r.URL.Path)})
	})
	return mux
}

func (s *Shim) serve(op func(*http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		out, err := op(r)
		s.write(w, out, err)
	}
}

func (s *Shim) write(w http.ResponseWriter, out any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		var ae *apiError
		if !errors.As(err, &ae) {
			s.log.Error("request", "error", err)
			ae = &apiError{http.StatusInternalServerError, "InternalServerException", err.Error()}
		}
		w.Header().Set("X-Amzn-ErrorType", ae.typ)
		w.WriteHeader(ae.status)
		_ = json.NewEncoder(w).Encode(map[string]string{"Message": ae.msg})
		return
	}
	if out == nil {
		out = struct{}{}
	}
	_ = json.NewEncoder(w).Encode(out)
}

// group returns the schedule group a request names, the default one when
// it names none, which must be the default one or one of the configured
// groups.
func (s *Shim) group(g string) (string, error) {
	if g == "" || g == DefaultGroup || slices.Contains(s.cfg.Groups, g) {
		return cmp.Or(g, DefaultGroup), nil
	}
	return "", &apiError{http.StatusNotFound, "ResourceNotFoundException", fmt.Sprintf("Schedule group %s does not exist.", g)}
}

// parse reads and checks a create or update body into a schedule named
// by the request's path.
func (s *Shim) parse(r *http.Request) (*Schedule, error) {
	n := r.PathValue("name")
	if !name.MatchString(n) {
		return nil, validation("invalid schedule name %q", n)
	}
	var in input
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		return nil, validation("malformed request body: %v", err)
	}
	g, err := s.group(in.GroupName)
	if err != nil {
		return nil, err
	}
	switch {
	case in.FlexibleTimeWindow == nil:
		return nil, validation("FlexibleTimeWindow is required")
	case in.Target == nil || in.Target.Arn == "" || in.Target.RoleArn == "":
		return nil, validation("Target with Arn and RoleArn is required")
	case in.Target.Input == "":
		return nil, validation("the shim needs a Target.Input to send")
	case in.StartDate != nil || in.EndDate != nil || in.KmsKeyArn != "":
		return nil, validation("the shim supports no StartDate, EndDate or KmsKeyArn")
	}
	switch w := in.FlexibleTimeWindow; w.Mode {
	case "OFF":
	case "FLEXIBLE":
		// The shim fires at the start of the window, which is inside it.
		if w.MaximumWindowInMinutes == nil || *w.MaximumWindowInMinutes < 1 || *w.MaximumWindowInMinutes > 1440 {
			return nil, validation("FlexibleTimeWindow.MaximumWindowInMinutes must be 1 to 1440 in FLEXIBLE mode")
		}
	default:
		return nil, validation("FlexibleTimeWindow.Mode must be OFF or FLEXIBLE")
	}
	if _, _, err := queue(in.Target.Arn); err != nil {
		return nil, validation("%v", err)
	}
	interval, recurring, err := every(in.ScheduleExpression, s.cfg.Minute)
	if err != nil {
		return nil, validation("%v", err)
	}
	when := time.Now().Add(interval)
	next, cron, err := cronNext(in.ScheduleExpression, in.ScheduleExpressionTimezone, time.Now())
	if err != nil {
		return nil, validation("%v", err)
	}
	if cron {
		when = next
	}
	if !recurring && !cron {
		if when, err = due(in.ScheduleExpression, in.ScheduleExpressionTimezone); err != nil {
			return nil, validation("%v", err)
		}
	}
	state := in.State
	if state == "" {
		state = "ENABLED"
	}
	if state != "ENABLED" && state != "DISABLED" {
		return nil, validation("State must be ENABLED or DISABLED")
	}
	after := in.ActionAfterCompletion
	if after == "" {
		after = "NONE"
	}
	if after != "NONE" && after != "DELETE" {
		return nil, validation("ActionAfterCompletion must be NONE or DELETE")
	}
	return &Schedule{
		Name:                       n,
		GroupName:                  g,
		ScheduleExpression:         in.ScheduleExpression,
		ScheduleExpressionTimezone: in.ScheduleExpressionTimezone,
		Description:                in.Description,
		State:                      state,
		ActionAfterCompletion:      after,
		FlexibleTimeWindow:         *in.FlexibleTimeWindow,
		Target:                     *in.Target,
		ClientToken:                in.ClientToken,
		Due:                        when,
		Every:                      interval,
		Cron:                       cron,
	}, nil
}

type arnOutput struct{ ScheduleArn string }

// same reports whether two schedules were made from the same request.
func same(a, b *Schedule) bool {
	x, y := *a, *b
	x.CreationDate, x.LastModificationDate, x.Fired = time.Time{}, time.Time{}, false
	y.CreationDate, y.LastModificationDate, y.Fired = time.Time{}, time.Time{}, false
	// A rate() or cron() schedule's first time follows its request's
	// arrival.
	if x.Every > 0 || x.Cron {
		x.Due, y.Due = time.Time{}, time.Time{}
	}
	return reflect.DeepEqual(x, y)
}

func (s *Shim) create(r *http.Request) (any, error) {
	sc, err := s.parse(r)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	sc.CreationDate, sc.LastModificationDate = now, now
	err = s.change(func(m map[string]*Schedule) error {
		if old, ok := m[sc.key()]; ok {
			// A retry the SDK sends with the same idempotency token and
			// the same request succeeds, as it does on AWS.
			if sc.ClientToken != "" && old.ClientToken == sc.ClientToken && same(old, sc) {
				return nil
			}
			return conflict(sc.Name)
		}
		m[sc.key()] = sc
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.log.Info("created", "schedule", sc.key(), "due", sc.Due)
	return arnOutput{sc.Arn(s.cfg.Region)}, nil
}

func (s *Shim) update(r *http.Request) (any, error) {
	sc, err := s.parse(r)
	if err != nil {
		return nil, err
	}
	err = s.change(func(m map[string]*Schedule) error {
		old, ok := m[sc.key()]
		if !ok {
			return notFound(sc.Name)
		}
		sc.CreationDate, sc.LastModificationDate = old.CreationDate, time.Now()
		m[sc.key()] = sc
		delete(s.retry, sc.key())
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.log.Info("updated", "schedule", sc.key(), "due", sc.Due)
	return arnOutput{sc.Arn(s.cfg.Region)}, nil
}

func (s *Shim) delete(r *http.Request) (any, error) {
	n := r.PathValue("name")
	g, err := s.group(r.URL.Query().Get("groupName"))
	if err != nil {
		return nil, err
	}
	k := key(g, n)
	err = s.change(func(m map[string]*Schedule) error {
		if _, ok := m[k]; !ok {
			return notFound(n)
		}
		delete(m, k)
		delete(s.retry, k)
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.log.Info("deleted", "schedule", k)
	return nil, nil
}

// getOutput is GetSchedule's body. Its dates are epoch seconds, as
// REST-JSON writes a timestamp in a body.
type getOutput struct {
	Arn, Name, GroupName       string
	ScheduleExpression         string
	ScheduleExpressionTimezone string `json:",omitempty"`
	Description                string `json:",omitempty"`
	State                      string
	ActionAfterCompletion      string
	FlexibleTimeWindow         FlexibleTimeWindow
	Target                     Target
	CreationDate               float64
	LastModificationDate       float64
}

func (s *Shim) get(r *http.Request) (any, error) {
	n := r.PathValue("name")
	g, err := s.group(r.URL.Query().Get("groupName"))
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sc, ok := s.schedules[key(g, n)]
	if !ok {
		return nil, notFound(n)
	}
	return getOutput{
		Arn: sc.Arn(s.cfg.Region), Name: sc.Name, GroupName: sc.GroupName,
		ScheduleExpression: sc.ScheduleExpression, ScheduleExpressionTimezone: sc.ScheduleExpressionTimezone,
		Description: sc.Description, State: sc.State, ActionAfterCompletion: sc.ActionAfterCompletion,
		FlexibleTimeWindow: sc.FlexibleTimeWindow, Target: sc.Target,
		CreationDate: seconds(sc.CreationDate), LastModificationDate: seconds(sc.LastModificationDate),
	}, nil
}

func seconds(t time.Time) float64 { return float64(t.UnixMilli()) / 1000 }
