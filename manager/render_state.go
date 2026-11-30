// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package manager

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/consul-template/template"
)

const (
	// renderStateVersion is the schema version of the persisted render state.
	// A state file written by another version is ignored so the digests are
	// recomputed safely instead of being misinterpreted.
	renderStateVersion = 1

	// renderStateFileMode is the permission used for the state file. It may
	// contain the digests of secret material rendered into templates, so it is
	// only readable by the owner.
	renderStateFileMode = 0o600

	// renderStateDirMode is the permission used for the state file's parent
	// directory.
	renderStateDirMode = 0o700
)

// renderStateEntry records the digest of a template's rendered contents.
//
// Applied is the digest of the last render whose child process action
// (commands and reload) completed successfully. Pending is the digest of a
// render whose action was started but has not been confirmed successful; it is
// written before the action so a crash mid-action can be detected on the next
// start. Pending is never treated as applied.
type renderStateEntry struct {
	Applied   string    `json:"applied,omitempty"`
	Pending   string    `json:"pending,omitempty"`
	PendingAt time.Time `json:"pending_at,omitempty"`
}

// renderStateFile is the on-disk representation of the render state.
type renderStateFile struct {
	Version   int                          `json:"version"`
	Templates map[string]*renderStateEntry `json:"templates"`
}

// renderStateStore persists, per template, the digest of the last rendered
// contents whose child action succeeded. It is safe for concurrent use.
//
// The store never advances Applied before the action succeeded. A Pending
// digest marks an action that was (or may have been) interrupted; it is kept
// after a failure so the next run retries instead of silently skipping.
type renderStateStore struct {
	path string

	mu      sync.Mutex
	entries map[string]*renderStateEntry

	// recompute is set when the state file could not be trusted. Unknown
	// templates then need their action run instead of being treated as a
	// first start, so a digest that could not be read never silently skips an
	// owed action.
	recompute bool
}

// renderStateStores keeps one store per path so that several DedupManagers in
// the same process (for example when a Runner is reloaded, or in tests) share
// consistent in-memory state instead of overwriting each other's writes.
var (
	renderStateStoresMu sync.Mutex
	renderStateStores   = make(map[string]*renderStateStore)
)

// openRenderStateStore returns the shared store for path, loading it from disk
// the first time it is requested. A missing file means "first start"; an
// unreadable or corrupted file is logged and treated as empty so the digests
// are recomputed safely rather than the run being silently skipped.
func openRenderStateStore(path string) *renderStateStore {
	renderStateStoresMu.Lock()
	defer renderStateStoresMu.Unlock()

	if s, ok := renderStateStores[path]; ok {
		return s
	}

	s := &renderStateStore{
		path:    path,
		entries: make(map[string]*renderStateEntry),
	}
	s.load()
	renderStateStores[path] = s
	return s
}

// digestContents returns the SHA-256 digest of rendered template output.
func digestContents(contents []byte) string {
	sum := sha256.Sum256(contents)
	return hex.EncodeToString(sum[:])
}

// validDigest reports whether d is empty or a hex-encoded SHA-256 digest.
func validDigest(d string) bool {
	if d == "" {
		return true
	}
	if len(d) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(d)
	return err == nil
}

// load populates the store from disk. Any problem is treated as "no usable
// state": the caller recomputes the digests and the next save replaces the
// file. A warning is always logged so corruption is not silent.
func (s *renderStateStore) load() {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[WARN] (dedup) could not read render state file %q, "+
				"recomputing digests: %v", s.path, err)
			s.recompute = true
		}
		return
	}

	var file renderStateFile
	if err := json.Unmarshal(raw, &file); err != nil {
		log.Printf("[WARN] (dedup) render state file %q is corrupt, "+
			"recomputing digests: %v", s.path, err)
		s.recompute = true
		return
	}
	if file.Version != renderStateVersion {
		log.Printf("[WARN] (dedup) render state file %q has unsupported version %d, "+
			"recomputing digests", s.path, file.Version)
		s.recompute = true
		return
	}

	for id, entry := range file.Templates {
		if entry == nil || id == "" {
			continue
		}
		if !validDigest(entry.Applied) || !validDigest(entry.Pending) {
			log.Printf("[WARN] (dedup) render state file %q contains an invalid "+
				"digest for template %s, recomputing its digest", s.path, id)
			s.recompute = true
			continue
		}
		e := *entry
		if e.Pending != "" {
			log.Printf("[INFO] (dedup) recovering unfinished render action for "+
				"template %s from %q", id, s.path)
		}
		s.entries[id] = &e
	}
}

// saveLocked writes the state atomically: the new contents are written to a
// temporary file in the same directory, synced, and renamed over the state
// file. A partially written state file is therefore never observed.
func (s *renderStateStore) saveLocked() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, renderStateDirMode); err != nil {
		return fmt.Errorf("failed to create render state directory: %v", err)
	}

	file := renderStateFile{
		Version:   renderStateVersion,
		Templates: s.entries,
	}
	raw, err := json.Marshal(&file)
	if err != nil {
		return fmt.Errorf("failed to encode render state: %v", err)
	}

	tmp, err := os.CreateTemp(dir, ".dedup-state-")
	if err != nil {
		return fmt.Errorf("failed to create temporary render state file: %v", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return fmt.Errorf("failed to write render state: %v", err)
	}
	if err := tmp.Chmod(renderStateFileMode); err != nil {
		tmp.Close()
		return fmt.Errorf("failed to set render state permissions: %v", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("failed to sync render state: %v", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("failed to close render state: %v", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("failed to replace render state: %v", err)
	}
	// The file now holds the recomputed digests, so it is trustworthy again.
	s.recompute = false
	return nil
}

// applied returns the digest of the last successfully applied render.
func (s *renderStateStore) applied(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.entries[id]
	if !ok || entry.Applied == "" {
		return "", false
	}
	return entry.Applied, true
}

// needsApply reports whether the rendered digest has to be applied to the
// child process.
//
// An unknown template (no state yet) is not forced: the normal renderer
// comparison decides, preserving first-start behaviour. After a corrupt or
// unreadable state file, however, the digest cannot be trusted, so the action
// is run (a safe recompute) instead of being skipped. A pending entry means an
// earlier action was interrupted or failed: it is retried when it matches the
// current content, or when nothing was ever confirmed applied. A digest that
// differs from the applied one means the content was never confirmed applied
// (for example the process stopped after writing the file but before running
// the action), so it must run.
func (s *renderStateStore) needsApply(id, digest string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.entries[id]
	if !ok {
		// A corrupt file means the previous digest is unknown. Running the
		// action is safe (the child process receives the current content) and
		// avoids silently skipping work that may still be owed.
		return s.recompute && digest != ""
	}
	if entry.Pending != "" {
		if entry.Applied == "" || entry.Pending == digest {
			return true
		}
	}
	return entry.Applied != "" && entry.Applied != digest
}

// begin records the digests of the templates whose actions are about to run.
// The pending marker is persisted before the action so a crash is detectable.
// A failure to persist is reported to the caller but does not abort the run.
func (s *renderStateStore) begin(digests map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	for id, digest := range digests {
		entry := s.entries[id]
		if entry == nil {
			entry = new(renderStateEntry)
			s.entries[id] = entry
		}
		entry.Pending = digest
		entry.PendingAt = now
	}
	return s.saveLocked()
}

// commit promotes the pending digests to applied after every action in the
// batch succeeded.
func (s *renderStateStore) commit(ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, id := range ids {
		entry := s.entries[id]
		if entry == nil || entry.Pending == "" {
			continue
		}
		entry.Applied = entry.Pending
		entry.Pending = ""
		entry.PendingAt = time.Time{}
	}
	return s.saveLocked()
}

// fail rolls back an action that did not succeed. The applied digest is
// deliberately not advanced, so it still points at the previous successfully
// applied content, and the pending marker is kept so a later run retries the
// action instead of silently skipping it.
//
// Nothing is written here: begin already persisted the pending marker, and the
// applied digest was never changed. Keeping the file untouched also means a
// failure cannot corrupt state that was already valid.
func (s *renderStateStore) fail(ids []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	log.Printf("[WARN] (dedup) render action for %d template(s) failed, keeping "+
		"the previous digest so it is retried", len(ids))
}

// settle clears an owed action when the current content has reverted to the
// previously applied digest: the child process already has that content, so
// the pending marker no longer represents work to do. It is a no-op when
// nothing is pending.
func (s *renderStateStore) settle(id, digest string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.entries[id]
	if !ok || entry.Pending == "" || entry.Applied != digest {
		return nil
	}
	entry.Pending = ""
	entry.PendingAt = time.Time{}
	return s.saveLocked()
}

// pendingIDs returns the templates with an unfinished action.
func (s *renderStateStore) pendingIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var ids []string
	for id, entry := range s.entries {
		if entry.Pending != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

// defaultRenderStateFile derives the state file path from the dedup prefix and
// the set of templates. It lives in the user cache directory (falling back to
// the temporary directory) so it survives a process restart and is scoped to
// the de-duplication deployment rather than colliding with an unrelated one.
// Deployments with several consul-template processes rendering the same
// templates on one host should set state_file explicitly.
func defaultRenderStateFile(prefix string, templates []*template.Template) string {
	dir, err := os.UserCacheDir()
	if err != nil || dir == "" {
		dir = os.TempDir()
	}

	ids := make([]string, 0, len(templates)+1)
	ids = append(ids, prefix)
	for _, tmpl := range templates {
		ids = append(ids, tmpl.ID())
	}
	sort.Strings(ids)

	sum := sha256.Sum256([]byte(strings.Join(ids, "\x00")))
	return filepath.Join(dir, "consul-template",
		fmt.Sprintf("dedup-%s.state", hex.EncodeToString(sum[:8])))
}
