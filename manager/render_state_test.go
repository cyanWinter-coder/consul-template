// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package manager

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// newTestRenderState returns a store backed by a fresh file in a temporary
// directory. It bypasses the process-wide store registry by constructing the
// struct directly, which also makes each test independent.
func newTestRenderState(t *testing.T) *renderStateStore {
	t.Helper()
	s := &renderStateStore{
		path:    filepath.Join(t.TempDir(), "state.json"),
		entries: make(map[string]*renderStateEntry),
	}
	return s
}

func TestRenderState_FirstStart(t *testing.T) {
	s := newTestRenderState(t)

	// A template that has never been seen does not force an action: the normal
	// renderer behaviour decides, which keeps first-start behaviour unchanged.
	if s.needsApply("id", "digest") {
		t.Fatal("unknown template must not force an action")
	}
	if _, ok := s.applied("id"); ok {
		t.Fatal("no applied digest expected on first start")
	}
}

func TestRenderState_CommitPersistsAcrossRestart(t *testing.T) {
	s := newTestRenderState(t)
	digest := digestContents([]byte("hello"))

	err := s.begin(map[string]string{"id": digest})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"id"}

	// While the action is pending the digest must not count as applied.
	if applied, ok := s.applied("id"); ok {
		t.Fatalf("digest must not be applied before commit, got %q", applied)
	}
	if !s.needsApply("id", digest) {
		t.Fatal("pending action must need apply")
	}

	if err := s.commit(ids); err != nil {
		t.Fatal(err)
	}

	// A new process (a fresh store reading the same file) sees the applied
	// digest and must not treat identical content as a change again.
	reloaded := &renderStateStore{
		path:    s.path,
		entries: make(map[string]*renderStateEntry),
	}
	reloaded.load()
	if applied, ok := reloaded.applied("id"); !ok || applied != digest {
		t.Fatalf("applied digest not persisted: %q, %v", applied, ok)
	}
	if reloaded.needsApply("id", digest) {
		t.Fatal("unchanged content must not need apply after restart")
	}
	if !reloaded.needsApply("id", digestContents([]byte("other"))) {
		t.Fatal("changed content must need apply")
	}
}

func TestRenderState_CorruptFileFallsBackToRecompute(t *testing.T) {
	s := newTestRenderState(t)
	if err := os.WriteFile(s.path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}

	s.load()
	if _, ok := s.applied("id"); ok {
		t.Fatal("corrupt state must not report an applied digest")
	}
	// "Safe recompute": the digest cannot be trusted, so the action is run
	// rather than the change being silently skipped.
	if !s.needsApply("id", "digest") {
		t.Fatal("corrupt state must force a safe recompute")
	}

	// A later commit replaces the corrupt file with valid state.
	err := s.begin(map[string]string{"id": "digest"})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"id"}
	if err := s.commit(ids); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		t.Fatal(err)
	}
	var file renderStateFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("state file not rewritten as valid JSON: %v", err)
	}
	if file.Version != renderStateVersion {
		t.Fatalf("unexpected version: %d", file.Version)
	}
}

func TestRenderState_InvalidDigestIsDropped(t *testing.T) {
	s := newTestRenderState(t)

	file := renderStateFile{
		Version: renderStateVersion,
		Templates: map[string]*renderStateEntry{
			"bad": {Applied: "not-a-digest"},
		},
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.path, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	s.load()
	if _, ok := s.applied("bad"); ok {
		t.Fatal("entry with an invalid digest must be dropped")
	}
}

func TestRenderState_FailureKeepsPreviousDigestAndRetries(t *testing.T) {
	s := newTestRenderState(t)
	first := digestContents([]byte("first"))
	second := digestContents([]byte("second"))

	err := s.begin(map[string]string{"id": first})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"id"}
	if err := s.commit(ids); err != nil {
		t.Fatal(err)
	}

	// A new render starts and its action fails.
	err = s.begin(map[string]string{"id": second})
	if err != nil {
		t.Fatal(err)
	}
	ids = []string{"id"}
	s.fail(ids)

	// The applied digest rolls back to the previous one and the failed action
	// remains owed so a later run retries it.
	if applied, ok := s.applied("id"); !ok || applied != first {
		t.Fatalf("applied digest must stay at the previous value, got %q, %v", applied, ok)
	}
	if !s.needsApply("id", second) {
		t.Fatal("failed action must be retried")
	}

	// The previous (rolled back) content is what the child already has, so it
	// does not need an action. Settling clears the owed action for it.
	if s.needsApply("id", first) {
		t.Fatal("previous content must not need apply")
	}
	if err := s.settle("id", first); err != nil {
		t.Fatal(err)
	}
	if applied, ok := s.applied("id"); !ok || applied != first {
		t.Fatalf("settling must not change the applied digest: %q, %v", applied, ok)
	}
	reloaded := &renderStateStore{path: s.path, entries: make(map[string]*renderStateEntry)}
	reloaded.load()
	if pending := reloaded.pendingIDs(); len(pending) != 0 {
		t.Fatalf("settled action must not remain pending: %#v", pending)
	}
}

func TestRenderState_FailureOnFirstRenderRetries(t *testing.T) {
	s := newTestRenderState(t)
	digest := digestContents([]byte("content"))

	err := s.begin(map[string]string{"id": digest})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"id"}
	s.fail(ids)

	// Even though there is no previous digest, the unfinished action means the
	// first render must be retried rather than silently skipped.
	if !s.needsApply("id", digest) {
		t.Fatal("first failed action must be retried")
	}
}

func TestRenderState_UnfinishedActionRecoveredOnStartup(t *testing.T) {
	s := newTestRenderState(t)
	digest := digestContents([]byte("content"))

	// begin persists a pending digest, simulating a crash mid-action.
	if err := s.begin(map[string]string{"id": digest}); err != nil {
		t.Fatal(err)
	}

	reloaded := &renderStateStore{
		path:    s.path,
		entries: make(map[string]*renderStateEntry),
	}
	reloaded.load()

	pending := reloaded.pendingIDs()
	if len(pending) != 1 || pending[0] != "id" {
		t.Fatalf("unfinished action not recognized at startup: %#v", pending)
	}
	// Recovery must treat the action as owed even when the content is
	// identical to the pending digest.
	if !reloaded.needsApply("id", digest) {
		t.Fatal("recovered action must be retried")
	}
}

func TestRenderState_ConcurrentBatchesAreSerialized(t *testing.T) {
	dedup := &DedupManager{}

	var mu sync.Mutex
	var current, observedMax int
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			unlock := dedup.LockApply()
			defer unlock()

			mu.Lock()
			current++
			if current > observedMax {
				observedMax = current
			}
			mu.Unlock()

			mu.Lock()
			current--
			mu.Unlock()
		}()
	}
	wg.Wait()

	if observedMax != 1 {
		t.Fatalf("only one batch may hold the execution right, observed %d", observedMax)
	}
}

func TestRenderState_AtomicReplace(t *testing.T) {
	s := newTestRenderState(t)

	err := s.begin(map[string]string{"id": "a"})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"id"}
	if err := s.commit(ids); err != nil {
		t.Fatal(err)
	}

	// No temporary files may be left behind after a successful save.
	entries, err := os.ReadDir(filepath.Dir(s.path))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() != "state.json" {
			t.Fatalf("unexpected leftover file %q", entry.Name())
		}
	}

	info, err := os.Stat(s.path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != renderStateFileMode {
		t.Fatalf("state file must be owner-only, got %o", mode)
	}
}
