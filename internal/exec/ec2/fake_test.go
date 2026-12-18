package ec2_test

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/exec/ec2"
)

// The images a launch names to choose how the fake behaves.
const (
	imageBoots        = "ami-boots"
	imageStaysBooting = "ami-stays-booting"
	imageMissing      = "ami-missing"
	imageNoCapacity   = "ami-no-capacity"
	imagePartial      = "ami-partial"
	imageUnbuilt      = "latest-unbuilt"
)

// fakeEC2 stands in for EC2 and EventBridge: it launches instances,
// moves them through their states, and hands the backend each state
// change as EventBridge would, a little after the call that caused it, as
// EC2's events follow its API's answers.
type fakeEC2 struct {
	mu        sync.Mutex
	next      int
	instances map[string]ec2.Instance
	launches  []ec2.Launch
	bound     map[string]string
	bindErr   error
	launchErr error
	backend   *ec2.Backend
	notices   chan ec2.Notice
	done      chan struct{}
}

func newFakeEC2() *fakeEC2 {
	f := &fakeEC2{instances: map[string]ec2.Instance{}, bound: map[string]string{}, notices: make(chan ec2.Notice, 1000), done: make(chan struct{})}
	go f.deliver()
	return f
}

func (f *fakeEC2) deliver() {
	defer close(f.done)
	for n := range f.notices {
		time.Sleep(20 * time.Millisecond)
		f.mu.Lock()
		b := f.backend
		f.mu.Unlock()
		if err := b.Observe(context.Background(), n); err != nil {
			panic(err)
		}
	}
}

func (f *fakeEC2) close() {
	close(f.notices)
	<-f.done
}

func (f *fakeEC2) set(id, state string) {
	i := f.instances[id]
	i.State = state
	f.instances[id] = i
	f.notices <- ec2.Notice{InstanceID: id, State: state, At: time.Now()}
}

func (f *fakeEC2) Launch(_ context.Context, l ec2.Launch) (string, []ec2.LaunchError, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.launchErr != nil {
		return "", nil, f.launchErr
	}
	f.launches = append(f.launches, l)
	switch l.Image {
	case imageMissing:
		return "", []ec2.LaunchError{{Code: "InvalidAMIID.NotFound", Message: "The image id '[" + l.Image + "]' does not exist"}}, nil
	case imageNoCapacity:
		return "", []ec2.LaunchError{{Code: "InsufficientInstanceCapacity", Message: "no c7g.large"}, {Code: "InsufficientInstanceCapacity", Message: "no m7g.large"}}, nil
	case imageUnbuilt:
		return "", []ec2.LaunchError{{Code: ec2.NoImageBuilt, Message: "no environment image latest for arm64"}}, nil
	case imagePartial:
		return "", []ec2.LaunchError{{Code: "Unsupported", Message: "m7g.large isn't offered in this zone"}, {Code: "InsufficientInstanceCapacity", Message: "no c7g.large"}}, nil
	}
	f.next++
	id := fmt.Sprintf("i-%017d", f.next)
	f.instances[id] = ec2.Instance{ID: id, EnvID: l.EnvID, State: "pending"}
	if l.Image != imageStaysBooting {
		f.set(id, "running")
	}
	return id, nil, nil
}

func (f *fakeEC2) Instances(_ context.Context, envID string) ([]ec2.Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []ec2.Instance
	for _, i := range f.instances {
		if i.EnvID == envID {
			out = append(out, i)
		}
	}
	return out, nil
}

func (f *fakeEC2) Instance(_ context.Context, id string) (ec2.Instance, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, ok := f.instances[id]
	return i, ok, nil
}

func (f *fakeEC2) Terminate(_ context.Context, ids []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		if i, ok := f.instances[id]; ok && !i.Gone() {
			f.set(id, "shutting-down")
			f.set(id, "terminated")
		}
	}
	return nil
}

func (f *fakeEC2) Bind(_ context.Context, credential, instanceID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.bindErr != nil {
		return f.bindErr
	}
	f.bound[credential] = instanceID
	return nil
}

// attach makes b the backend f delivers its notices to.
func (f *fakeEC2) attach(b *ec2.Backend) *ec2.Backend {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.backend = b
	return b
}
