// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package manager

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/hashicorp/consul-template/config"
)

// newRenderStateRunner builds a Runner with de-duplication enabled and a
// private render state file. De-duplication is not started, so the runner acts
// as a local instance whose child actions still use the persisted digests.
func newRenderStateRunner(t *testing.T, stateFile, destination string, command []string) *Runner {
	t.Helper()

	c := config.TestConfig(&config.Config{
		Dedup: &config.DedupConfig{
			Enabled:   config.Bool(true),
			StateFile: config.String(stateFile),
		},
		Templates: &config.TemplateConfigs{
			&config.TemplateConfig{
				Contents:    config.String("hello"),
				Destination: config.String(destination),
				Command:     command,
			},
		},
	})

	r, err := NewRunner(c, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.dedup.StateFilePath(); got != stateFile {
		t.Fatalf("unexpected state file path: %q", got)
	}
	return r
}

// TestRenderState_FailedActionIsRetried verifies that a failed child action
// neither advances the persisted digest nor prevents the action from being
// retried on the next run when the rendered file no longer changes.
func TestRenderState_FailedActionIsRetried(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	destination := filepath.Join(dir, "output")
	marker := filepath.Join(dir, "marker")

	// Fails the first time it runs, then succeeds without touching the
	// template output (so only the action is being retried).
	command := []string{"sh -c 'if [ ! -f " + marker + " ]; then touch " + marker +
		"; exit 1; fi'"}
	r := newRenderStateRunner(t, stateFile, destination, command)

	if err := r.Run(); err == nil {
		t.Fatal("expected the failing command to surface an error")
	}

	if _, err := os.Stat(destination); err != nil {
		t.Fatalf("template should be rendered even when the command fails: %v", err)
	}

	// The applied digest must not have advanced, and the action stays owed.
	digest := digestContents([]byte("hello"))
	tmpl := r.templates[0]
	if applied, ok := r.dedup.AppliedDigest(tmpl); ok && applied == digest {
		t.Fatal("digest must not be applied when the action failed")
	}
	if !r.dedup.NeedsApply(tmpl, digest) {
		t.Fatal("failed action must be retried")
	}

	// The output file is now unchanged, so a naive implementation would skip
	// the command. The persisted pending digest must make it run again.
	if err := r.Run(); err != nil {
		t.Fatalf("retry should succeed: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("command was not retried: %v", err)
	}
	if applied, ok := r.dedup.AppliedDigest(tmpl); !ok || applied != digest {
		t.Fatalf("digest should be applied after a successful retry: %q, %v", applied, ok)
	}

	// A further run with identical content must not run the action again.
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := r.Run(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("unchanged content must not run the command again")
	}
}

// TestRenderState_SuccessfulActionSurvivesRestart verifies that a restarted
// instance, which re-renders the same content, does not treat it as a change.
func TestRenderState_SuccessfulActionSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	destination := filepath.Join(dir, "output")
	marker := filepath.Join(dir, "marker")

	command := []string{"sh -c 'touch " + marker + "'"}

	r := newRenderStateRunner(t, stateFile, destination, command)
	if err := r.Run(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("first run should execute the command: %v", err)
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}

	// Simulate a restart by loading the state from disk into a new manager.
	restarted := &renderStateStore{path: stateFile, entries: make(map[string]*renderStateEntry)}
	restarted.load()
	r2 := newRenderStateRunner(t, stateFile, destination, command)
	r2.dedup.state = restarted

	if err := r2.Run(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("restart must not run the action for already applied content")
	}
}

// TestRenderState_UnfinishedActionIsRetriedOnStartup verifies that a pending
// digest left by an interrupted action forces the action to run on the first
// render after a restart, even though the destination is already correct.
func TestRenderState_UnfinishedActionIsRetriedOnStartup(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	destination := filepath.Join(dir, "output")
	marker := filepath.Join(dir, "marker")

	r := newRenderStateRunner(t, stateFile, destination, []string{"sh -c 'touch " + marker + "'"})
	tmpl := r.templates[0]

	// Record an action that was started but never confirmed, and write the
	// destination as the crashed process would have left it.
	applied := digestContents([]byte("hello"))
	if err := r.dedup.state.begin(map[string]string{tmpl.ID(): applied}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(destination, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	restarted := &renderStateStore{path: stateFile, entries: make(map[string]*renderStateEntry)}
	restarted.load()
	if pending := restarted.pendingIDs(); len(pending) != 1 {
		t.Fatalf("unfinished action not recognized: %#v", pending)
	}
	r.dedup.state = restarted

	if err := r.Run(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("unfinished action should be retried on startup: %v", err)
	}
	if got, ok := r.dedup.AppliedDigest(tmpl); !ok || got != applied {
		t.Fatalf("digest should be applied after recovery: %q, %v", got, ok)
	}
}

// TestRenderState_FirstStartAndNoChangePreserved verifies that a fresh state
// and unchanged content keep the original behaviour: the command only runs for
// an actual render, and an existing correct destination is left alone.
func TestRenderState_FirstStartAndNoChangePreserved(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	destination := filepath.Join(dir, "output")
	marker := filepath.Join(dir, "marker")

	if err := os.WriteFile(destination, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	r := newRenderStateRunner(t, stateFile, destination, []string{"sh -c 'touch " + marker + "'"})
	if err := r.Run(); err != nil {
		t.Fatal(err)
	}

	// First start with an already correct file does not run the command, just
	// like before this feature.
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("first start with unchanged content must not run the command")
	}
	if err := r.Run(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("a no-change run must not run the command")
	}
}

// TestRenderState_CorruptStateRecomputes verifies that a corrupt state file
// does not make the runner silently skip work: it falls back to recomputing
// and rewriting the state.
func TestRenderState_CorruptStateRecomputes(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	destination := filepath.Join(dir, "output")

	if err := os.WriteFile(stateFile, []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	r := newRenderStateRunner(t, stateFile, destination, nil)
	if err := r.Run(); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(destination); err != nil {
		t.Fatalf("template should render after corrupt state: %v", err)
	}
	applied, ok := r.dedup.AppliedDigest(r.templates[0])
	if !ok || applied != digestContents([]byte("hello")) {
		t.Fatalf("state should be recomputed and written: %q, %v", applied, ok)
	}
}
