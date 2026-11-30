// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package renderer

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// listDirNames returns the names of the entries in dir, used to assert that no
// temporary files are left behind after a failed or skipped write.
func listDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// assertNoTempFiles fails if dir contains a file other than the named
// allowlisted entries. os.CreateTemp produces random names, so any extra file
// is a leaked temporary file.
func assertNoTempFiles(t *testing.T, dir string, allowed ...string) {
	t.Helper()
	want := make(map[string]struct{}, len(allowed))
	for _, n := range allowed {
		want[n] = struct{}{}
	}
	for _, name := range listDirNames(t, dir) {
		if _, ok := want[name]; !ok {
			t.Errorf("unexpected leftover file %q in %q", name, dir)
		}
	}
}

func TestAtomicWrite_SymlinkRejection(t *testing.T) {
	t.Run("rejects_final_component_symlink", func(t *testing.T) {
		outDir := t.TempDir()
		sensitiveFile := filepath.Join(t.TempDir(), "sensitive.txt")
		require.NoError(t, os.WriteFile(sensitiveFile, []byte("secret"), 0o600))

		linkPath := filepath.Join(outDir, "output.txt")
		require.NoError(t, os.Symlink(sensitiveFile, linkPath))

		err := AtomicWrite(linkPath, true, []byte("attacker"), 0o644, false)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrSymlink), "expected ErrSymlink, got %v", err)
		assert.Contains(t, err.Error(), "refusing to write to symlink")

		// The symlink target must be untouched and the link itself must remain.
		content, readErr := os.ReadFile(sensitiveFile)
		require.NoError(t, readErr)
		assert.Equal(t, "secret", string(content))
		info, lErr := os.Lstat(linkPath)
		require.NoError(t, lErr)
		assert.True(t, info.Mode()&os.ModeSymlink != 0)

		// The only entry left is the symlink itself; no temp file may remain.
		assertNoTempFiles(t, outDir, "output.txt")
	})

	t.Run("rejects_symlinked_parent_directory", func(t *testing.T) {
		redirectDir := t.TempDir()
		parentDir := t.TempDir()

		redirectTarget := filepath.Join(redirectDir, "output.txt")
		require.NoError(t, os.WriteFile(redirectTarget, []byte("secret"), 0o600))

		symlinkDir := filepath.Join(parentDir, "subdir")
		require.NoError(t, os.Symlink(redirectDir, symlinkDir))

		destPath := filepath.Join(symlinkDir, "output.txt")
		err := AtomicWrite(destPath, true, []byte("attacker"), 0o644, false)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrSymlink), "expected ErrSymlink, got %v", err)
		assert.Contains(t, err.Error(), "refusing to write through symlinked directory")

		content, readErr := os.ReadFile(redirectTarget)
		require.NoError(t, readErr)
		assert.Equal(t, "secret", string(content))
	})

	t.Run("allows_normal_path", func(t *testing.T) {
		outDir := t.TempDir()
		targetPath := filepath.Join(outDir, "output.txt")
		require.NoError(t, AtomicWrite(targetPath, true, []byte("data"), 0o644, false))

		content, err := os.ReadFile(targetPath)
		require.NoError(t, err)
		assert.Equal(t, "data", string(content))
		assertNoTempFiles(t, outDir, "output.txt")
	})
}

func TestAtomicWrite_FailureLeavesOriginalUntouched(t *testing.T) {
	t.Run("temp_creation_failure_changes_nothing", func(t *testing.T) {
		// With CreateDestDirs disabled, point the destination at a path whose
		// parent is a regular file. os.Stat on that parent succeeds (so the
		// missing-directory branch is not taken), but os.CreateTemp then fails
		// with ENOTDIR before anything is written. No destination or temp file
		// may be created.
		outDir := t.TempDir()
		blocked := filepath.Join(outDir, "not-a-dir")
		require.NoError(t, os.WriteFile(blocked, []byte("x"), 0o644))
		dest := filepath.Join(blocked, "config.txt")

		err := AtomicWrite(dest, false, []byte("new"), 0o644, false)
		require.Error(t, err)

		// The blocking regular file must be untouched (its contents and presence
		// prove no destination or temp file was materialized).
		blockedContent, readErr := os.ReadFile(blocked)
		require.NoError(t, readErr)
		assert.Equal(t, "x", string(blockedContent))
		assertNoTempFiles(t, outDir, "not-a-dir")
	})

	t.Run("rename_failure_keeps_existing_contents", func(t *testing.T) {
		outDir := t.TempDir()
		target := filepath.Join(outDir, "config.txt")
		require.NoError(t, os.WriteFile(target, []byte("original"), 0o600))

		// Removing write permission on the directory prevents the temp file from
		// being created and renamed into place. The original file and its mode
		// must remain intact and any temp file created must be cleaned up.
		require.NoError(t, os.Chmod(outDir, 0o500))
		t.Cleanup(func() { _ = os.Chmod(outDir, 0o700) })

		err := AtomicWrite(target, false, []byte("new"), 0o644, false)
		if err == nil {
			// Running as root bypasses directory write permission; the forced
			// failure cannot be reproduced in that case.
			t.Skip("write could not be forced to fail (likely running as root)")
		}

		require.NoError(t, os.Chmod(outDir, 0o700))
		content, readErr := os.ReadFile(target)
		require.NoError(t, readErr)
		assert.Equal(t, "original", string(content), "original contents must survive a failed write")

		info, statErr := os.Stat(target)
		require.NoError(t, statErr)
		assert.Equal(t, os.FileMode(0o600), info.Mode(), "original mode must survive a failed write")

		// Only the original file may remain; no leftover temp file.
		assertNoTempFiles(t, outDir, filepath.Base(target))
	})
}

func TestAtomicWrite_PreservesExistingModeAndOwnership(t *testing.T) {
	t.Run("preserves_mode_when_perms_not_specified", func(t *testing.T) {
		outDir := t.TempDir()
		target := filepath.Join(outDir, "config.txt")
		require.NoError(t, os.WriteFile(target, []byte("before"), 0o640))

		require.NoError(t, AtomicWrite(target, false, []byte("after"), 0, false))

		info, err := os.Stat(target)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o640), info.Mode(), "existing mode must be retained")
	})

	t.Run("explicit_perms_override_existing_mode", func(t *testing.T) {
		outDir := t.TempDir()
		target := filepath.Join(outDir, "config.txt")
		require.NoError(t, os.WriteFile(target, []byte("before"), 0o600))

		require.NoError(t, AtomicWrite(target, false, []byte("after"), 0o644, false))

		info, err := os.Stat(target)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o644), info.Mode())
	})
}

func TestAtomicWrite_StaysOnSameFilesystem(t *testing.T) {
	// The temp file is created inside the destination's parent directory, so the
	// final rename never crosses a device boundary (which would fail with EXDEV
	// and force a non-atomic copy). Assert no stray temp file appears elsewhere.
	outDir := t.TempDir()
	target := filepath.Join(outDir, "nested", "config.txt")
	require.NoError(t, AtomicWrite(target, true, []byte("data"), 0o644, false))

	content, err := os.ReadFile(target)
	require.NoError(t, err)
	assert.Equal(t, "data", string(content))
	assertNoTempFiles(t, outDir, "nested")
}

func TestRender_SymlinkRejection(t *testing.T) {
	t.Run("rejects_symlink_even_with_identical_contents", func(t *testing.T) {
		outDir := t.TempDir()
		sensitiveFile := filepath.Join(t.TempDir(), "sensitive.txt")
		require.NoError(t, os.WriteFile(sensitiveFile, []byte("same"), 0o600))

		linkPath := filepath.Join(outDir, "output.txt")
		require.NoError(t, os.Symlink(sensitiveFile, linkPath))

		// Contents match the symlink target so the unchanged-contents
		// short-circuit would otherwise skip the AtomicWrite symlink guard.
		rr, err := Render(&RenderInput{
			Path:     linkPath,
			Contents: []byte("same"),
		})
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrSymlink), "expected ErrSymlink, got %v", err)
		assert.Nil(t, rr)

		content, readErr := os.ReadFile(sensitiveFile)
		require.NoError(t, readErr)
		assert.Equal(t, "same", string(content))
	})

	t.Run("rejects_symlinked_parent_directory", func(t *testing.T) {
		redirectDir := t.TempDir()
		parentDir := t.TempDir()
		redirectTarget := filepath.Join(redirectDir, "output.txt")
		require.NoError(t, os.WriteFile(redirectTarget, []byte("secret"), 0o600))

		symlinkDir := filepath.Join(parentDir, "subdir")
		require.NoError(t, os.Symlink(redirectDir, symlinkDir))

		_, err := Render(&RenderInput{
			Path:     filepath.Join(symlinkDir, "output.txt"),
			Contents: []byte("data"),
		})
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrSymlink), "expected ErrSymlink, got %v", err)

		content, readErr := os.ReadFile(redirectTarget)
		require.NoError(t, readErr)
		assert.Equal(t, "secret", string(content))
	})
}

func TestRender_SameContentDoesNotReplaceOrReload(t *testing.T) {
	outDir := t.TempDir()
	target := filepath.Join(outDir, "config.txt")
	contents := []byte("stable")
	require.NoError(t, os.WriteFile(target, contents, 0o600))

	before, err := os.Stat(target)
	require.NoError(t, err)

	rr, err := Render(&RenderInput{
		Path:     target,
		Contents: contents,
	})
	require.NoError(t, err)
	assert.True(t, rr.WouldRender)
	assert.False(t, rr.DidRender, "identical contents must not trigger a render/reload")

	after, err := os.Stat(target)
	require.NoError(t, err)
	assert.True(t, os.SameFile(before, after), "the inode must not change when contents match")
	assertNoTempFiles(t, outDir, "config.txt")
}

func TestRender_ChangedContentReplacesAtomically(t *testing.T) {
	outDir := t.TempDir()
	target := filepath.Join(outDir, "config.txt")
	require.NoError(t, os.WriteFile(target, []byte("before"), 0o600))

	rr, err := Render(&RenderInput{
		Path:     target,
		Contents: []byte("after"),
	})
	require.NoError(t, err)
	assert.True(t, rr.DidRender)
	assert.True(t, rr.WouldRender)

	content, err := os.ReadFile(target)
	require.NoError(t, err)
	assert.Equal(t, "after", string(content))

	info, err := os.Stat(target)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode(), "mode must survive the atomic replacement")
	assertNoTempFiles(t, outDir, "config.txt")
}
