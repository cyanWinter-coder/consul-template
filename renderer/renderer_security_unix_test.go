// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

//go:build !windows
// +build !windows

package renderer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAtomicWrite_PreservesOwnership(t *testing.T) {
	outDir := t.TempDir()
	target := filepath.Join(outDir, "config.txt")
	require.NoError(t, os.WriteFile(target, []byte("before"), 0o600))

	wantUid, wantGid, err := getFileOwnership(target)
	require.NoError(t, err)

	// Replace the file with different contents. The replacement is a new
	// inode, but AtomicWrite must copy the original owner onto the temp file
	// before the rename so ownership survives.
	require.NoError(t, AtomicWrite(target, false, []byte("after"), 0o600, false))

	gotUid, gotGid, err := getFileOwnership(target)
	require.NoError(t, err)
	assert.Equal(t, wantUid, gotUid, "owner uid must be preserved across replacement")
	assert.Equal(t, wantGid, gotGid, "owner gid must be preserved across replacement")
}
