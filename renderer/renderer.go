// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package renderer

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/pkg/errors"
)

const (
	// DefaultFilePerms are the default file permissions for files rendered onto
	// disk when a specific file permission has not already been specified.
	DefaultFilePerms = 0o644
)

var (
	// ErrNoParentDir is the error returned with the parent directory is missing
	// and the user disabled it.
	ErrNoParentDir = errors.New("parent directory is missing")

	// ErrMissingDest is the error returned with the destination is empty.
	ErrMissingDest = errors.New("missing destination")

	// ErrSymlink is the error returned when the destination path, or its
	// immediate parent, is a symbolic link. Rendering through a symlink could
	// overwrite an unintended file, so it is refused using the same policy as
	// the template "writeToFile" helper.
	ErrSymlink = errors.New("refusing to render through a symlink")
)

// RenderInput is used as input to the render function.
type RenderInput struct {
	Backup         bool
	Contents       []byte
	CreateDestDirs bool
	Dry            bool
	DryStream      io.Writer
	Path           string
	Perms          os.FileMode
	User, Group    string
}

// RenderResult is returned and stored. It contains the status of the render
// operation.
type RenderResult struct {
	// DidRender indicates if the template rendered to disk. This will be false in
	// the event of an error, but it will also be false in dry mode or when the
	// template on disk matches the new result.
	DidRender bool

	// WouldRender indicates if the template would have rendered to disk. This
	// will return false in the event of an error, but will return true in dry
	// mode or when the template on disk matches the new result.
	WouldRender bool

	// Contents are the actual contents of the resulting template from the render
	// operation.
	Contents []byte
}

type Renderer func(*RenderInput) (*RenderResult, error)

// Render atomically renders a file contents to disk, returning a result of
// whether it would have rendered and actually did render.
func Render(i *RenderInput) (*RenderResult, error) {
	uid, err := lookupUser(i.User)
	if err != nil {
		return nil, errors.Wrap(err, "failed looking up user")
	}
	gid, err := lookupGroup(i.Group)
	if err != nil {
		return nil, errors.Wrap(err, "failed looking up group")
	}

	// Enforce the symlink policy before any read or write. Without this, a
	// destination that is itself a symlink could pass the unchanged-contents
	// short-circuit below and never reach the guard inside AtomicWrite.
	if err := rejectSymlink(filepath.Dir(i.Path), i.Path); err != nil {
		return nil, err
	}

	existing, err := os.ReadFile(i.Path)
	fileExists := !os.IsNotExist(err)
	if err != nil && fileExists {
		return nil, errors.Wrap(err, "failed reading file")
	}

	var chownNeeded bool

	if fileExists {
		chownNeeded, err = isChownNeeded(i.Path, uid, gid)
		if err != nil {
			log.Printf("[WARN] (runner) could not determine existing output file's permissions")
			chownNeeded = true
		}
	}

	if bytes.Equal(existing, i.Contents) && fileExists && !chownNeeded {
		return &RenderResult{
			DidRender:   false,
			WouldRender: true,
			Contents:    existing,
		}, nil
	}

	if i.Dry {
		fmt.Fprintf(i.DryStream, "> %s\n%s", i.Path, i.Contents)
	} else {
		if err := AtomicWrite(i.Path, i.CreateDestDirs, i.Contents, i.Perms, i.Backup); err != nil {
			return nil, errors.Wrap(err, "failed writing file")
		}

		if err = setFileOwnership(i.Path, uid, gid); err != nil {
			return nil, errors.Wrap(err, "failed setting file ownership")
		}
	}

	return &RenderResult{
		DidRender:   true,
		WouldRender: true,
		Contents:    i.Contents,
	}, nil
}

// AtomicWrite accepts a destination path and the template contents. It writes
// the template contents to a TempFile on disk, returning if any errors occur.
//
// The TempFile is always created in the destination's own parent directory so
// that the final rename stays on the same filesystem; renaming across devices
// is not atomic (it fails with EXDEV) and would require a non-atomic copy
// fallback, which is deliberately avoided.
//
// If the parent destination directory does not exist, it will be created
// automatically with permissions 0755. To use a different permission, create
// the directory first or use `chmod` in a Command.
//
// The destination path and its immediate parent are checked with Lstat and, if
// either is a symbolic link, AtomicWrite returns ErrSymlink without touching
// anything. This mirrors the symlink policy of the "writeToFile" template
// helper and prevents the render from being redirected onto another file.
//
// If the destination path exists, all attempts will be made to preserve the
// existing file permissions and ownership. If permissions cannot be read, an
// error is returned. Ownership preservation is best-effort because a
// non-privileged process may not be permitted to chown; such a failure is
// logged rather than fatal. If the file does not exist, it is created
// automatically with permissions 0644. To use a different permission, create
// the destination file first or use `chmod` in a Command.
//
// All permission and ownership changes are applied to the TempFile before the
// rename. The existing destination is only replaced once the new contents have
// been fully written, synced and made ready, so any failure before that point
// leaves the original file untouched.
//
// If no errors occur, the Tempfile is "renamed" (moved) to the destination
// path.
//
// Please note that this is only atomic on POSIX systems. It is not atomic on
// Windows and it is impossible to rename atomically on Windows. For more on
// this see: https://github.com/golang/go/issues/22397#issuecomment-498856679
func AtomicWrite(path string, createDestDirs bool, contents []byte, perms os.FileMode, backup bool) error {
	if path == "" {
		return ErrMissingDest
	}

	parent := filepath.Dir(path)
	if _, err := os.Stat(parent); os.IsNotExist(err) {
		if createDestDirs {
			if err := os.MkdirAll(parent, 0o755); err != nil {
				return err
			}
		} else {
			return ErrNoParentDir
		}
	} else if err != nil {
		return err
	}

	// Reject symlinks before creating anything so that a redirected path can
	// never be written. Lstat does not follow the final path component.
	if err := rejectSymlink(parent, path); err != nil {
		return err
	}

	f, err := os.CreateTemp(parent, "")
	if err != nil {
		return err
	}
	// The TempFile is removed on every non-rename exit path. After a
	// successful rename the name no longer exists, making this a no-op.
	defer os.Remove(f.Name())

	if _, err := f.Write(contents); err != nil {
		return err
	}

	if err := f.Sync(); err != nil {
		return err
	}

	if err := f.Close(); err != nil {
		return err
	}

	// If the user did not explicitly set permissions, attempt to lookup the
	// current permissions on the file. If the file does not exist, fall back to
	// the default. Otherwise, inherit the current permissions and ownership.
	var existingPerms os.FileMode = DefaultFilePerms
	currentInfo, err := os.Stat(path)
	if err != nil {
		if !os.IsNotExist(err) {
			return err
		}
	} else {
		existingPerms = currentInfo.Mode()

		// The file exists, so try to preserve the ownership as well. This is
		// applied to the TempFile so the replacement carries the same owner.
		if err := preserveFilePermissions(f.Name(), currentInfo); err != nil {
			log.Printf("[WARN] (runner) could not preserve file permissions for %q: %v",
				f.Name(), err)
		}
	}

	if perms == 0 {
		perms = existingPerms
	}

	if err := os.Chmod(f.Name(), perms); err != nil {
		return err
	}

	// If we got this far, it means we are about to save the file. Copy the
	// current file so we have a backup. Note that os.Link preserves the Mode.
	// The backup is created immediately before the rename and a failure here is
	// non-fatal: the destination itself is still replaced atomically.
	if backup {
		bak, old := path+".bak", path+".old.bak"
		os.Rename(bak, old) // ignore error
		if err := os.Link(path, bak); err != nil {
			log.Printf("[WARN] (runner) could not backup %q: %v", path, err)
		} else {
			os.Remove(old) // ignore error
		}
	}

	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}

	return nil
}

// rejectSymlink reports ErrSymlink when the destination's immediate parent or
// the destination itself is a symbolic link. It uses Lstat so symlinks are
// inspected rather than followed. A missing destination is permitted; only an
// existing symlink is refused.
func rejectSymlink(parent, path string) error {
	dirInfo, err := os.Lstat(parent)
	if err != nil {
		return errors.Wrapf(err, "failed to stat directory %q", parent)
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 {
		return errors.Wrapf(ErrSymlink, "refusing to write through symlinked directory %q", parent)
	}

	fileInfo, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.Wrapf(err, "failed to stat %q", path)
	}
	if fileInfo.Mode()&os.ModeSymlink != 0 {
		return errors.Wrapf(ErrSymlink, "refusing to write to symlink %q", path)
	}

	return nil
}

// intPtr returns a pointer to the given int.
func intPtr(i int) *int {
	return &i
}
