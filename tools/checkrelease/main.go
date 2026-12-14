// Command checkrelease checks that a Linux release binary is what the plugin promises: a
// static, pure-Go executable (it runs on any Linux, whatever its glibc) built with the Go
// toolchain go.mod pins. It is run on the binaries `goreleaser release --snapshot` builds, in
// the PR check and in the release candidate test, so a change that would publish anything else
// fails before it merges or ships.
//
//	checkrelease [-gomod go.mod] <binary or .gz>...
//	checkrelease -newest [-gomod go.mod] [-index https://go.dev/dl/?mode=json&include=all]
//
// -newest checks the pinned toolchain is the newest patch of its Go line, so a release is not
// built with a Go that has missed security fixes. It needs the network, so only the release
// candidate runs it.
package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"debug/buildinfo"
	"debug/elf"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

const defaultIndex = "https://go.dev/dl/?mode=json&include=all"

func main() {
	gomod := flag.String("gomod", "go.mod", "the go.mod that pins the toolchain")
	newest := flag.Bool("newest", false, "check the pinned toolchain is the newest patch of its Go line")
	index := flag.String("index", defaultIndex, "the Go release index, for -newest")
	flag.Parse()

	pinned, err := pinnedToolchain(*gomod)
	if err != nil {
		fail(err)
	}

	if *newest {
		resp, err := (&http.Client{Timeout: time.Minute}).Get(*index)
		if err != nil {
			fail(fmt.Errorf("reading the Go release index: %w", err))
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			fail(fmt.Errorf("reading the Go release index: %s", resp.Status))
		}
		if err := checkNewest(resp.Body, pinned); err != nil {
			fail(err)
		}
		fmt.Printf("ok: %s is the newest patch of its Go line\n", pinned)
		return
	}

	if flag.NArg() == 0 {
		fail(errors.New("no binary given"))
	}
	bad := false
	for _, path := range flag.Args() {
		problems := checkFile(path, pinned)
		for _, p := range problems {
			fmt.Fprintf(os.Stderr, "FAIL %s: %s\n", path, p)
		}
		if len(problems) == 0 {
			fmt.Printf("ok: %s is static, pure Go, built with %s\n", path, pinned)
		} else {
			bad = true
		}
	}
	if bad {
		os.Exit(1)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "FAIL:", err)
	os.Exit(1)
}

// pinnedToolchain returns the version of go.mod's `toolchain` line. A go.mod with none is an
// error: without the line the build takes whichever Go is installed, or the `go` line's.
func pinnedToolchain(gomod string) (string, error) {
	f, err := os.Open(gomod)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) == 2 && fields[0] == "toolchain" {
			return fields[1], nil
		}
	}
	if err := sc.Err(); err != nil {
		return "", err
	}
	return "", fmt.Errorf("%s has no toolchain line: add one (go mod edit -toolchain=go1.X.Y) so every release builds with the same Go", gomod)
}

// checkFile reads a binary, or a .gz of one (what goreleaser publishes), and returns what is wrong with it.
func checkFile(path, want string) []string {
	data, err := os.ReadFile(path)
	if err != nil {
		return []string{err.Error()}
	}
	if strings.HasSuffix(path, ".gz") {
		zr, err := gzip.NewReader(bytes.NewReader(data))
		if err == nil {
			data, err = io.ReadAll(zr)
		}
		if err != nil {
			return []string{fmt.Sprintf("not a readable gzip file: %v", err)}
		}
	}
	return checkBinary(bytes.NewReader(data), want)
}

// checkBinary returns what is wrong with a binary: not a static ELF, not built with cgo off, or
// built with a Go other than want.
func checkBinary(r io.ReaderAt, want string) []string {
	var problems []string

	f, err := elf.NewFile(r)
	if err != nil {
		return []string{fmt.Sprintf("not a Linux (ELF) binary: %v", err)}
	}
	defer func() { _ = f.Close() }()
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP {
			problems = append(problems, "dynamically linked: it asks for a program interpreter (the system's libc loader), so it needs the system's glibc")
		}
	}
	if libs, err := f.ImportedLibraries(); err == nil && len(libs) > 0 {
		problems = append(problems, fmt.Sprintf("dynamically linked: it needs shared libraries %v", libs))
	}

	bi, err := buildinfo.Read(r)
	if err != nil {
		return append(problems, fmt.Sprintf("not a Go binary: %v", err))
	}
	if bi.GoVersion != want {
		problems = append(problems, fmt.Sprintf("built with %s, but go.mod pins %s", bi.GoVersion, want))
	}
	cgo := "(not recorded)"
	for _, s := range bi.Settings {
		if s.Key == "CGO_ENABLED" {
			cgo = s.Value
		}
	}
	if cgo != "0" {
		problems = append(problems, fmt.Sprintf("built with CGO_ENABLED=%s, not 0", cgo))
	}
	return problems
}

// checkNewest reads the Go release index (a JSON list of {"version": "go1.26.12"}) and fails
// when pinned is not the highest patch of its Go line.
func checkNewest(index io.Reader, pinned string) error {
	var releases []struct {
		Version string `json:"version"`
	}
	if err := json.NewDecoder(index).Decode(&releases); err != nil {
		return fmt.Errorf("reading the Go release index: %w", err)
	}
	line, pinnedPatch, ok := splitPatch(pinned)
	if !ok {
		return fmt.Errorf("toolchain %q is not a go1.X.Y release", pinned)
	}
	newest, seen := -1, false
	for _, r := range releases {
		l, patch, ok := splitPatch(r.Version)
		if ok && l == line {
			seen = true
			newest = max(newest, patch)
		}
	}
	if !seen {
		return fmt.Errorf("the Go release index lists no %s release", line)
	}
	if newest > pinnedPatch {
		return fmt.Errorf("go.mod pins %s, but %s.%d is out: bump the toolchain line (go mod edit -toolchain=%s.%d)", pinned, line, newest, line, newest)
	}
	return nil
}

// splitPatch splits go1.26.12 into its line (go1.26) and patch (12). A release candidate such as go1.26rc1 has none.
func splitPatch(v string) (line string, patch int, ok bool) {
	i := strings.LastIndex(v, ".")
	if i < 0 || strings.Count(v, ".") != 2 {
		return "", 0, false
	}
	n, err := strconv.Atoi(v[i+1:])
	if err != nil {
		return "", 0, false
	}
	return v[:i], n, true
}
