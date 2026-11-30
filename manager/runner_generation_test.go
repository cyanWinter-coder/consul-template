// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package manager

import (
	"os"
	"testing"

	"github.com/hashicorp/consul-template/config"
	dep "github.com/hashicorp/consul-template/dependency"
	"github.com/hashicorp/consul-template/watch"
)

// newNoDepRunner builds a runner with a single dependency-free template,
// which does not require a live Consul or Vault server.
func newNoDepRunner(t *testing.T) *Runner {
	t.Helper()

	out, err := os.CreateTemp(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}

	c := config.DefaultConfig().Merge(&config.Config{
		Once: true,
		Templates: &config.TemplateConfigs{
			&config.TemplateConfig{
				Contents:    config.String("test"),
				Destination: config.String(out.Name()),
			},
		},
	})
	c.Finalize()

	r, err := NewRunner(c, true)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// newCurrentView registers a non-polling view for d on the runner's watcher and
// marks it as the current generation. It mirrors what watcher.Add sets up
// without starting a goroutine that needs a reachable upstream.
func newCurrentView(r *Runner, d dep.Dependency) *watch.View {
	view, err := watch.NewView(&watch.NewViewInput{
		Dependency: d,
		Clients:    nil,
		ID:         r.watcher.TestingNextViewID(),
	})
	if err != nil {
		panic(err)
	}

	r.watcher.TestingSetCurrentView(d, view)
	return view
}

func TestRunner_renderGenerationMonotonic(t *testing.T) {
	r := newNoDepRunner(t)

	first := r.beginRenderGeneration()
	second := r.beginRenderGeneration()
	third := r.beginRenderGeneration()

	if first == 0 || second <= first || third <= second {
		t.Fatalf("expected monotonically increasing generations, got %d, %d, %d",
			first, second, third)
	}
	if r.latestGeneration() != third {
		t.Fatalf("expected latest generation %d, got %d", third, r.latestGeneration())
	}
}

func TestRunner_claimPublishOnlyLatest(t *testing.T) {
	r := newNoDepRunner(t)

	first := r.beginRenderGeneration()
	second := r.beginRenderGeneration()

	// The older generation lost the race while rendering and must not publish.
	if r.claimPublish(first) {
		t.Fatal("expected superseded generation to be rejected")
	}

	// The latest generation publishes exactly once.
	if !r.claimPublish(second) {
		t.Fatal("expected latest generation to be accepted")
	}
	if r.claimPublish(second) {
		t.Fatal("expected the same generation not to publish twice")
	}

	// A brand new generation after that is publishable again.
	third := r.beginRenderGeneration()
	if !r.claimPublish(third) {
		t.Fatal("expected newer generation to be accepted")
	}
}

func TestRunner_runWithGenerationDiscardsSupersededResults(t *testing.T) {
	r := newNoDepRunner(t)

	// Allocate two generations; only the second is allowed to publish.
	stale := r.beginRenderGeneration()
	current := r.beginRenderGeneration()

	if err := r.runWithGeneration(stale); err != nil {
		t.Fatal(err)
	}

	r.renderEventsLock.RLock()
	_, stalePublished := r.renderEvents[r.templates[0].ID()]
	r.renderEventsLock.RUnlock()
	if stalePublished {
		t.Fatal("superseded generation must not publish render events")
	}

	if err := r.runWithGeneration(current); err != nil {
		t.Fatal(err)
	}

	r.renderEventsLock.RLock()
	event, ok := r.renderEvents[r.templates[0].ID()]
	r.renderEventsLock.RUnlock()
	if !ok || event == nil {
		t.Fatal("expected latest generation to publish a render event")
	}
}

func TestRunner_supersededGenerationSkipsDiskWrite(t *testing.T) {
	// A run that loses the generation race before its template is written must
	// leave the destination file untouched; the latest generation owns the
	// write instead.
	out, err := os.CreateTemp(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	destination := out.Name()
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}

	c := config.DefaultConfig().Merge(&config.Config{
		Templates: &config.TemplateConfigs{
			&config.TemplateConfig{
				Contents:    config.String("fresh"),
				Destination: config.String(destination),
			},
		},
	})
	c.Finalize()

	r, err := NewRunner(c, false)
	if err != nil {
		t.Fatal(err)
	}

	stale := r.beginRenderGeneration()
	// Allocate a newer generation before the stale run reaches its write.
	r.beginRenderGeneration()
	if err := r.runWithGeneration(stale); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		t.Fatalf("expected superseded generation not to write the file, stat err=%v", err)
	}

	// The latest generation writes the file normally.
	if err := r.Run(); err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(destination)
	if err != nil {
		t.Fatal(err)
	}
	if string(contents) != "fresh" {
		t.Fatalf("expected latest generation to write %q, got %q", "fresh", contents)
	}
}

func TestRunner_receiveViewDropsStaleViews(t *testing.T) {
	r := newNoDepRunner(t)

	d, err := dep.NewKVGetQuery("gen-foo")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a live subscription: the dependency is tracked and the watcher
	// has a current view for it.
	r.dependenciesLock.Lock()
	r.dependencies[d.String()] = d
	r.dependenciesLock.Unlock()
	view := newCurrentView(r, d)
	if !r.watcher.IsCurrentView(view) {
		t.Fatal("expected test view to be current")
	}

	generation := r.beginRenderGeneration()
	if !r.receiveView(view, generation) {
		t.Fatal("expected current view data to be accepted")
	}
	if _, ok := r.brain.Recall(d); !ok {
		t.Fatal("expected accepted data to be remembered in the brain")
	}

	// Removing the dependency releases the watcher and invalidates its view
	// generation. Any late data the old view delivers afterwards is dropped.
	r.diffAndUpdateDeps(map[string]dep.Dependency{})
	if r.watcher.IsCurrentView(view) {
		t.Fatal("expected removed view to be stale")
	}
	if r.receiveView(view, r.beginRenderGeneration()) {
		t.Fatal("expected stale view data to be rejected after removal")
	}
}

func TestRunner_removedDependencyIsNotResubscribed(t *testing.T) {
	r := newNoDepRunner(t)

	d, err := dep.NewKVGetQuery("gen-bar")
	if err != nil {
		t.Fatal(err)
	}

	r.dependenciesLock.Lock()
	r.dependencies[d.String()] = d
	r.dependenciesLock.Unlock()
	view := newCurrentView(r, d)

	if !r.watcher.Watching(d) {
		t.Fatal("expected dependency to be watched")
	}

	// A run whose dependency set no longer contains the dep releases the
	// watcher and forgets its data.
	r.diffAndUpdateDeps(map[string]dep.Dependency{})

	if r.watcher.Watching(d) {
		t.Fatal("expected watcher to be released for removed dependency")
	}
	if r.watcher.IsCurrentView(view) {
		t.Fatal("expected removed view generation to be invalidated")
	}
	if _, ok := r.brain.Recall(d); ok {
		t.Fatal("expected brain to forget removed dependency data")
	}

	// A later, unrelated run with an empty dependency set must not bring the
	// watcher back.
	r.diffAndUpdateDeps(map[string]dep.Dependency{})
	if r.watcher.Watching(d) {
		t.Fatal("removed dependency must not be re-subscribed by a later run")
	}
}

func TestRunner_receiveViewKeepsLastChange(t *testing.T) {
	r := newNoDepRunner(t)

	d, err := dep.NewKVGetQuery("gen-baz")
	if err != nil {
		t.Fatal(err)
	}

	r.dependenciesLock.Lock()
	r.dependencies[d.String()] = d
	r.dependenciesLock.Unlock()
	view := newCurrentView(r, d)

	// Model the Start loop's drain: several updates of the same dependency are
	// merged into one generation, and the last value is what ends up in the
	// brain.
	generation := r.beginRenderGeneration()
	values := []string{"one", "two", "three"}
	for _, v := range values {
		r.Receive(d, v)
	}

	if !r.receiveView(view, generation) {
		t.Fatal("expected final view data to be accepted")
	}

	got, ok := r.brain.Recall(d)
	if !ok {
		t.Fatal("expected brain to hold the last received value")
	}
	if got != values[len(values)-1] {
		t.Fatalf("expected last value %q, got %v", values[len(values)-1], got)
	}

	// An update arriving after the drain is not lost: it starts its own
	// generation on the next loop iteration and is accepted.
	nextGeneration := r.beginRenderGeneration()
	if !r.receiveView(view, nextGeneration) {
		t.Fatal("expected post-drain update to be accepted in a new generation")
	}
}

func TestRunner_concurrentChangesMergeIntoOneGeneration(t *testing.T) {
	r := newNoDepRunner(t)

	// Two dependencies reporting in the same upstream hiccup are drained into
	// the same generation and both accepted before the single Run.
	d1, err := dep.NewKVGetQuery("merge-one")
	if err != nil {
		t.Fatal(err)
	}
	d2, err := dep.NewKVGetQuery("merge-two")
	if err != nil {
		t.Fatal(err)
	}

	r.dependenciesLock.Lock()
	r.dependencies[d1.String()] = d1
	r.dependencies[d2.String()] = d2
	r.dependenciesLock.Unlock()

	view1 := newCurrentView(r, d1)
	view2 := newCurrentView(r, d2)

	generation := r.beginRenderGeneration()
	if !r.receiveView(view1, generation) || !r.receiveView(view2, generation) {
		t.Fatal("expected both views of the merged batch to be accepted")
	}
	if r.latestGeneration() != generation {
		t.Fatalf("expected merged batch to stay on generation %d, got %d",
			generation, r.latestGeneration())
	}
	if _, ok := r.brain.Recall(d1); !ok {
		t.Fatal("expected first dependency data to be remembered")
	}
	if _, ok := r.brain.Recall(d2); !ok {
		t.Fatal("expected second dependency data to be remembered")
	}
}
