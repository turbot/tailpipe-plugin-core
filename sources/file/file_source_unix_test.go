//go:build !windows

package file

import (
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
)

// A named pipe in a configured folder is not collected (opening one to read would block), and the log names it.
func TestFileSource_DiscoverArtifacts_SkipsPipes(t *testing.T) {
	root := t.TempDir()
	inside := filepath.Join(root, "inside.log")
	writeTestFile(t, inside)
	pipe := filepath.Join(root, "pipe.log")
	if err := syscall.Mkfifo(pipe, 0o600); err != nil {
		t.Skipf("cannot create a named pipe here: %v", err)
	}

	logs := captureLogs(t)
	artifacts := discover(t, root, "%{GREEDYDATA}.log")

	if want := []string{inside}; !reflect.DeepEqual(artifacts, want) {
		t.Errorf("DiscoverArtifacts() found %v, want %v", artifacts, want)
	}
	if !logs.skipped(t, pipe) {
		t.Errorf("log does not name the skipped pipe %s:\n%s", pipe, logs.String())
	}
}
