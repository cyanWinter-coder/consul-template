// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package watch

import (
	"fmt"
	"testing"
	"time"

	dep "github.com/hashicorp/consul-template/dependency"
)

func TestAdd_updatesMap(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	d := &TestDep{}
	if _, err := w.Add(d); err != nil {
		t.Fatal(err)
	}

	_, exists := w.depViewMap[d.String()]
	if !exists {
		t.Errorf("expected Add to append to map")
	}
}

func TestAdd_exists(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	d := &TestDep{}
	w.depViewMap[d.String()] = &View{}

	added, err := w.Add(d)
	if err != nil {
		t.Fatal(err)
	}

	if added != false {
		t.Errorf("expected Add to return false")
	}
}

func TestAdd_stopped(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	w.Stop()

	d := &TestDep{}
	added, err := w.Add(d)
	if err != nil {
		t.Fatal(err)
	}

	if added != false {
		t.Errorf("expected Add to return false when watcher is stopped")
	}

	if w.Watching(d) {
		t.Errorf("expected Add not to add dependency when watcher is stopped")
	}
}

func TestAdd_startsViewPoll(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	added, err := w.Add(&TestDep{})
	if err != nil {
		t.Fatal(err)
	}

	if added != true {
		t.Errorf("expected Add to return true")
	}

	select {
	case err := <-w.errCh:
		t.Fatal(err)
	case <-w.dataCh:
		// Got data, which means the poll was started
	}
}

func TestWatching_notExists(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	d := &TestDep{}
	if w.Watching(d) == true {
		t.Errorf("expected to not be watching")
	}
}

func TestWatching_exists(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	d := &TestDep{}
	if _, err := w.Add(d); err != nil {
		t.Fatal(err)
	}

	if w.Watching(d) == false {
		t.Errorf("expected to be watching")
	}
}

func TestRemove_exists(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	d := &TestDep{}
	if _, err := w.Add(d); err != nil {
		t.Fatal(err)
	}

	removed := w.Remove(d)
	if removed != true {
		t.Error("expected Remove to return true")
	}

	if _, ok := w.depViewMap[d.String()]; ok {
		t.Error("expected dependency to be removed")
	}
}

func TestRemove_doesNotExist(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	removed := w.Remove(&TestDep{})
	if removed != false {
		t.Fatal("expected Remove to return false")
	}
}

func TestSize_empty(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	if w.Size() != 0 {
		t.Errorf("expected %d to be %d", w.Size(), 0)
	}
}

func TestSize_returnsNumViews(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	for i := 0; i < 10; i++ {
		d := &TestDep{name: fmt.Sprintf("%d", i)}
		if _, err := w.Add(d); err != nil {
			t.Fatal(err)
		}
	}

	if w.Size() != 10 {
		t.Errorf("expected %d to be %d", w.Size(), 10)
	}
}

func TestAdd_assignsMonotonicViewIDs(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	first := &TestDep{name: "a"}
	if _, err := w.Add(first); err != nil {
		t.Fatal(err)
	}
	firstView := w.depViewMap[first.String()]

	if firstView.ViewID() == 0 {
		t.Fatal("expected new view to be assigned a non-zero id")
	}

	// Removing and re-adding the same dependency must produce a new view whose
	// id is greater than the superseded view's id.
	if removed := w.Remove(first); !removed {
		t.Fatal("expected remove to succeed")
	}
	if w.IsCurrentView(firstView) {
		t.Fatal("expected removed view to no longer be current")
	}

	if _, err := w.Add(first); err != nil {
		t.Fatal(err)
	}
	secondView := w.depViewMap[first.String()]
	if secondView.ViewID() <= firstView.ViewID() {
		t.Fatalf("expected replacement view id %d to exceed %d",
			secondView.ViewID(), firstView.ViewID())
	}
	if !w.IsCurrentView(secondView) {
		t.Fatal("expected replacement view to be current")
	}
	if w.IsCurrentView(firstView) {
		t.Fatal("expected superseded view to remain stale")
	}
}

func TestRemove_invalidatesLateViewData(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	d := &TestDep{name: "late"}
	if _, err := w.Add(d); err != nil {
		t.Fatal(err)
	}
	oldView := w.depViewMap[d.String()]

	// Wait for the once-poll to deliver its data, then remove the dependency.
	select {
	case <-w.dataCh:
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for view data")
	}
	if removed := w.Remove(d); !removed {
		t.Fatal("expected remove to succeed")
	}

	// The removed view can never be current again, even if a late publish from
	// its shutting-down poll lands after removal.
	if w.IsCurrentView(oldView) {
		t.Fatal("expected removed view to be stale")
	}

	// Re-adding creates a fresh, current view; the old one stays stale so its
	// late data cannot be mistaken for data of the new subscription.
	if _, err := w.Add(d); err != nil {
		t.Fatal(err)
	}
	newView := w.depViewMap[d.String()]
	if newView == oldView {
		t.Fatal("expected re-add to create a new view instance")
	}
	if !w.IsCurrentView(newView) || w.IsCurrentView(oldView) {
		t.Fatal("expected only the replacement view to be current")
	}
}

func TestStop_invalidatesAllViews(t *testing.T) {
	w := NewWatcher(&NewWatcherInput{
		Clients: dep.NewClientSet(),
		Once:    true,
	})

	d := &TestDep{name: "stopped"}
	if _, err := w.Add(d); err != nil {
		t.Fatal(err)
	}
	view := w.depViewMap[d.String()]

	w.Stop()

	if w.IsCurrentView(view) {
		t.Fatal("expected stop to invalidate every view generation")
	}
	if _, ok := w.currentViewID[d.String()]; ok {
		t.Fatal("expected currentViewID to be cleared on stop")
	}
}

func TestView_stopIsIdempotent(t *testing.T) {
	view, err := NewView(&NewViewInput{
		Dependency: &TestDep{},
		Clients:    dep.NewClientSet(),
		ID:         1,
	})
	if err != nil {
		t.Fatal(err)
	}

	// A per-dependency remove racing with a watcher-wide stop must not panic
	// on a double close of the stop channel.
	view.stop()
	view.stop()

	select {
	case <-view.stopCh:
	default:
		t.Fatal("expected stopCh to be closed")
	}
}
