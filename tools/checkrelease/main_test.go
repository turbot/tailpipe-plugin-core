package main

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// goVersion is the version of the `go` on PATH, which is the one build uses.
func goVersion(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("go", "env", "GOVERSION").Output()
	if err != nil {
		t.Fatalf("go env GOVERSION: %v", err)
	}
	return strings.TrimSpace(string(out))
}

// build compiles a tiny program for Linux with the `go` on PATH, and returns the binary's path.
func build(t *testing.T, goarch, cgo string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module fixture\n\ngo 1.21\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n\nfunc main() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "fixture")
	cmd := exec.Command("go", "build", "-o", out, ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+goarch, "CGO_ENABLED="+cgo, "GOTOOLCHAIN=local", "GOFLAGS=")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, b)
	}
	return out
}

func mustContain(t *testing.T, problems []string, want string) {
	t.Helper()
	if !strings.Contains(strings.Join(problems, "\n"), want) {
		t.Errorf("problems %q do not mention %q", problems, want)
	}
}

func TestCheckFileAcceptsStaticPureGoBuild(t *testing.T) {
	want := goVersion(t)
	for _, arch := range []string{"amd64", "arm64"} {
		if problems := checkFile(build(t, arch, "0"), want); len(problems) != 0 {
			t.Errorf("linux/%s: unexpected problems: %q", arch, problems)
		}
	}
}

func TestCheckFileReadsTheGzipGoreleaserPublishes(t *testing.T) {
	bin := build(t, "amd64", "0")
	data, err := os.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(data)
	_ = zw.Close()
	gz := filepath.Join(t.TempDir(), "plugin_linux_amd64.gz")
	if err := os.WriteFile(gz, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if problems := checkFile(gz, goVersion(t)); len(problems) != 0 {
		t.Errorf("unexpected problems: %q", problems)
	}
	if problems := checkFile(gz, "go1.0.0"); len(problems) == 0 {
		t.Error("a .gz of a binary built with another Go passed")
	}
	if err := os.WriteFile(gz, []byte("not gzip"), 0o600); err != nil {
		t.Fatal(err)
	}
	mustContain(t, checkFile(gz, goVersion(t)), "not a readable gzip")
}

func TestCheckFileRejectsAnotherGoVersion(t *testing.T) {
	problems := checkFile(build(t, "amd64", "0"), "go1.0.0")
	mustContain(t, problems, "built with "+goVersion(t)+", but go.mod pins go1.0.0")
}

func TestCheckFileRejectsCgoOn(t *testing.T) {
	// A program with no cgo package still records CGO_ENABLED=1 and links statically, so the setting is what the check reads.
	problems := checkFile(build(t, "amd64", "1"), goVersion(t))
	mustContain(t, problems, "CGO_ENABLED=1")
}

func TestCheckFileRejectsADynamicallyLinkedELF(t *testing.T) {
	// The smallest ELF64 with a PT_INTERP program header: what a glibc-linked executable has.
	var b bytes.Buffer
	le := binary.LittleEndian
	interp := []byte("/lib64/ld-linux-x86-64.so.2\x00")
	ident := []byte{0x7f, 'E', 'L', 'F', 2, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	b.Write(ident)
	for _, v := range []any{
		uint16(2), uint16(62), uint32(1), // ET_EXEC, EM_X86_64, EV_CURRENT
		uint64(0), uint64(64), uint64(0), // entry, phoff, shoff
		uint32(0), uint16(64), uint16(56), uint16(1), // flags, ehsize, phentsize, phnum
		uint16(0), uint16(0), uint16(0), // shentsize, shnum, shstrndx
		// the program header
		uint32(3), uint32(4), // PT_INTERP, PF_R
		uint64(120), uint64(0), uint64(0), // offset, vaddr, paddr
		uint64(len(interp)), uint64(len(interp)), uint64(1), // filesz, memsz, align
	} {
		if err := binary.Write(&b, le, v); err != nil {
			t.Fatal(err)
		}
	}
	b.Write(interp)
	path := filepath.Join(t.TempDir(), "dynamic")
	if err := os.WriteFile(path, b.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	mustContain(t, checkFile(path, goVersion(t)), "dynamically linked")
}

func TestCheckFileRejectsANonELFBinary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "script")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mustContain(t, checkFile(path, goVersion(t)), "not a Linux (ELF) binary")
	mustContain(t, checkFile(filepath.Join(t.TempDir(), "missing"), "go1.26.12"), "no such file")
}

func TestPinnedToolchain(t *testing.T) {
	dir := t.TempDir()
	write := func(s string) string {
		p := filepath.Join(dir, "go.mod")
		if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	got, err := pinnedToolchain(write("module m\n\ngo 1.26.0\n\ntoolchain go1.26.12\n"))
	if err != nil || got != "go1.26.12" {
		t.Errorf("got %q, %v", got, err)
	}
	// With no toolchain line the build takes the go line's version (or the installed Go): that is the failure.
	if _, err := pinnedToolchain(write("module m\n\ngo 1.26.0\n")); err == nil || !strings.Contains(err.Error(), "no toolchain line") {
		t.Errorf("a go.mod with no toolchain line passed: %v", err)
	}
	if _, err := pinnedToolchain(filepath.Join(dir, "missing.mod")); err == nil {
		t.Error("a missing go.mod passed")
	}
}

func TestCheckNewest(t *testing.T) {
	index := `[{"version":"go1.27.5"},{"version":"go1.26.12"},{"version":"go1.26.11"},{"version":"go1.26rc1"},{"version":"go1.25.9"}]`
	if err := checkNewest(strings.NewReader(index), "go1.26.12"); err != nil {
		t.Errorf("the newest patch of its line was refused: %v", err)
	}
	err := checkNewest(strings.NewReader(index), "go1.26.11")
	if err == nil || !strings.Contains(err.Error(), "go1.26.12 is out") {
		t.Errorf("an old patch passed: %v", err)
	}
	// Another line's newer release is no reason to move off this line.
	if err := checkNewest(strings.NewReader(index), "go1.25.9"); err != nil {
		t.Errorf("go1.25.9 is the newest 1.25: %v", err)
	}
	if err := checkNewest(strings.NewReader(index), "go1.24.1"); err == nil {
		t.Error("a line the index does not list passed")
	}
	if err := checkNewest(strings.NewReader(index), "go1.26rc1"); err == nil {
		t.Error("a release candidate passed")
	}
	if err := checkNewest(strings.NewReader("not json"), "go1.26.12"); err == nil {
		t.Error("an unreadable index passed")
	}
}
