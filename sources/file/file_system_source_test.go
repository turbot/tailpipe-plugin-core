package file

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/turbot/tailpipe-plugin-sdk/artifact_source_config"
	"github.com/turbot/tailpipe-plugin-sdk/context_values"
	"github.com/turbot/tailpipe-plugin-sdk/events"
	"github.com/turbot/tailpipe-plugin-sdk/row_source"
	"github.com/turbot/tailpipe-plugin-sdk/types"
)

type testObserver struct {
	Artifacts []string
}

func (t *testObserver) Notify(ctx context.Context, e events.Event) error {
	switch ty := e.(type) {
	case *events.ArtifactDiscovered:
		t.Artifacts = append(t.Artifacts, ty.Info.Name)
	}
	return nil
}

func TestFileSource_DiscoverArtifacts(t *testing.T) {
	type fields struct {
		paths      []string
		fileLayout string
		//config     []byte
	}

	tests := []struct {
		name              string
		fields            fields
		expectedArtifacts []string
		wantErr           bool
	}{
		{
			name: "pattern matches directory",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/%{WORD:org}/%{WORD:account_id}/CloudTrail/%{NOTSPACE:file_name}.%{WORD:ext}",
			},
			expectedArtifacts: []string{
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_3.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_3.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_3.log",
			},
		},
		{
			name: "pattern dos not match - one segment shorter directory",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/%{WORD:org}/%{WORD:account_id}/Cloud/%{WORD:region}/%{NOTSPACE:file_name}.%{WORD:ext}",
			},
			expectedArtifacts: []string{},
		},
		{
			name: "optional org with no org field in target path",
			fields: fields{
				paths:      []string{"./test_data/discover_test_no_org"},
				fileLayout: "AWSLogs/(%{WORD:org}/)?%{WORD:account_id}/CloudTrail/%{NOTSPACE:file_name}.%{WORD:ext}",
			},
			expectedArtifacts: []string{
				"./test_data/discover_test_no_org/AWSLogs/1/CloudTrail/1_1.log",
				"./test_data/discover_test_no_org/AWSLogs/1/CloudTrail/1_2.log",
				"./test_data/discover_test_no_org/AWSLogs/2/CloudTrail/2_1.log",
				"./test_data/discover_test_no_org/AWSLogs/2/CloudTrail/2_2.log",
				"./test_data/discover_test_no_org/AWSLogs/3/CloudTrail/3_1.log",
				"./test_data/discover_test_no_org/AWSLogs/3/CloudTrail/3_2.log",
			},
		},
		{
			name: "optional org with org field in target path",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/(%{WORD:org}/)?%{WORD:account_id}/CloudTrail/%{NOTSPACE:file_name}.%{WORD:ext}",
			},
			expectedArtifacts: []string{
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_3.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_3.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_3.log",
			},
		},
		{
			name: "wildcard at end of path (with file pattern)",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/%{WORD:org}/%{DATA}/%{WORD}.log",
			},
			expectedArtifacts: []string{
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_3.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_3.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_3.log",
			},
		},
		{
			name: "wildcard at end of path (NO file pattern)",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/%{WORD:org}/%{DATA}",
			},
			expectedArtifacts: []string{
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/4/CloudTrail/4_3.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/5/CloudTrail/5_3.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_1.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_2.log",
				"./test_data/discover_test_1/AWSLogs/org2/6/CloudTrail/6_3.log",
			},
		},
		{
			name: "pattern doe not match - file below pattern leaf",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/%{WORD:org}/%{WORD:account_id}/CloudTrail/%{WORD:region}/%{NOTSPACE:file_name}.%%{WORD:ext}",
			},
			expectedArtifacts: []string{},
		},
		{
			name: "no files",
			fields: fields{
				paths:      []string{"./test_data/discover_test_empty"},
				fileLayout: "AWSLogs/%{WORD:org}/%{WORD:account_id}/CloudTrail/%{WORD:region}/%{NOTSPACE:file_name}.%{WORD:ext}",
			},
			expectedArtifacts: []string{},
		},
		{
			name: "org1",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/org1/%{WORD:account_id}/CloudTrail/%{NOTSPACE:file_name}.%{WORD:ext}",
			},
			expectedArtifacts: []string{
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/1/CloudTrail/1_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/2/CloudTrail/2_2.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_1.log",
				"./test_data/discover_test_1/AWSLogs/org1/3/CloudTrail/3_2.log",
			},
		},
		{
			name: "org4 - empty",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/org4/%{WORD:account_id}/CloudTrail/%{NOTSPACE:file_name}.%{WORD:ext}",
			},
			expectedArtifacts: []string{},
		},
		{
			name: "org5 - does not exist",
			fields: fields{
				paths:      []string{"./test_data/discover_test_1"},
				fileLayout: "AWSLogs/org5/2/CloudTrail/%{NOTSPACE:file_name}.%{WORD:ext}",
			},
			expectedArtifacts: []string{},
		},
	}

	for _, tt := range tests {

		t.Run(tt.name, func(t *testing.T) {
			ctx := context_values.WithExecutionId(context.Background(), "test")

			config := &FileSourceConfig{
				ArtifactSourceConfigImpl: artifact_source_config.ArtifactSourceConfigImpl{
					FileLayout: &tt.fields.fileLayout,
				},
				Paths: tt.fields.paths,
			}

			s, err := getFileSource(ctx, t, config)
			if err != nil {
				t.Fatalf("failed to get file source")
			}

			// add an observer to the source
			var observer testObserver
			_ = s.AddObserver(&observer)

			// do the discovery
			err = s.DiscoverArtifacts(ctx)
			if err != nil {
				if !tt.wantErr {
					t.Fatalf("DiscoverArtifacts() error = %v, wantErr %v", err, tt.wantErr)
				}
				return
			}
			if len(observer.Artifacts) != len(tt.expectedArtifacts) {
				t.Fatalf("DiscoverArtifacts() expected %v artifacts, got %v", len(tt.expectedArtifacts), len(observer.Artifacts))
			}
			for i, expected := range tt.expectedArtifacts {
				e, _ := filepath.Abs(expected)
				if observer.Artifacts[i] != e {
					t.Errorf("DiscoverArtifacts() expected artifact %v, got %v", expected, observer.Artifacts[i])
				}
			}
		})
	}
}

func getFileSource(ctx context.Context, t *testing.T, config *FileSourceConfig) (*FileSource, error) {

	s := &FileSource{}
	any(s).(row_source.BaseSource).RegisterSource(s)

	// use dummy hcl to satisfy the init process
	hclBytes := []byte(`paths = ["."]`)
	err := s.Init(ctx, &row_source.RowSourceParams{SourceConfigData: types.NewSourceConfigData(hclBytes, hcl.Range{}, "file")})
	if err != nil {
		t.Fatalf("failed to init")
	}

	// NOW set the config

	// set the config
	s.Config = config

	// ensure all paths are absolute
	for i, p := range s.Config.Paths {
		abs, err := filepath.Abs(p)
		if err != nil {
			return nil, fmt.Errorf("error getting absolute path for %s: %v", p, err)
		}
		s.Config.Paths[i] = abs
	}

	return s, err
}

// THREAT-MODEL.md relies on the walk not following a link to a directory, so a link inside a configured folder
// (or a configured path that is itself one) cannot lead the source to files outside it.
func TestFileSource_DiscoverArtifacts_DoesNotFollowDirectoryLinks(t *testing.T) {
	outside := t.TempDir()
	writeTestFile(t, filepath.Join(outside, "secret.log"))

	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "inside.log"))
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Skipf("cannot create a symbolic link here: %v", err)
	}
	// a configured path that is itself a link to a directory
	rootLink := filepath.Join(t.TempDir(), "root-link")
	if err := os.Symlink(outside, rootLink); err != nil {
		t.Skipf("cannot create a symbolic link here: %v", err)
	}

	tests := []struct {
		name     string
		path     string
		expected []string
	}{
		{
			name:     "link inside the folder is not entered",
			path:     root,
			expected: []string{filepath.Join(root, "inside.log")},
		},
		{
			name:     "configured path that is a link is not entered",
			path:     rootLink,
			expected: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context_values.WithExecutionId(context.Background(), "test")
			layout := "%{GREEDYDATA}.log"
			config := &FileSourceConfig{
				ArtifactSourceConfigImpl: artifact_source_config.ArtifactSourceConfigImpl{FileLayout: &layout},
				Paths:                    []string{tt.path},
			}
			s, err := getFileSource(ctx, t, config)
			if err != nil {
				t.Fatalf("failed to get file source")
			}
			var observer testObserver
			_ = s.AddObserver(&observer)

			if err := s.DiscoverArtifacts(ctx); err != nil {
				t.Fatalf("DiscoverArtifacts() error = %v", err)
			}
			if !reflect.DeepEqual(observer.Artifacts, tt.expected) {
				t.Errorf("DiscoverArtifacts() found %v, want %v", observer.Artifacts, tt.expected)
			}
		})
	}
}

func writeTestFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("line\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// THREAT-MODEL.md relies on the source reading only regular files: a link to a file inside a configured folder is
// neither collected nor read, wherever it points, and the log names each one skipped.
func TestFileSource_DiscoverArtifacts_SkipsLinksToFiles(t *testing.T) {
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.log")
	writeTestFile(t, secret)

	root := t.TempDir()
	inside := filepath.Join(root, "inside.log")
	writeTestFile(t, inside)
	// a link to a file outside the configured folder, and one to a file inside it
	outsideLink := filepath.Join(root, "outside-link.log")
	insideLink := filepath.Join(root, "inside-link.log")
	if err := os.Symlink(secret, outsideLink); err != nil {
		t.Skipf("cannot create a symbolic link here: %v", err)
	}
	if err := os.Symlink(inside, insideLink); err != nil {
		t.Skipf("cannot create a symbolic link here: %v", err)
	}

	logs := captureLogs(t)
	artifacts := discover(t, root, "%{GREEDYDATA}.log")

	if want := []string{inside}; !reflect.DeepEqual(artifacts, want) {
		t.Errorf("DiscoverArtifacts() found %v, want %v", artifacts, want)
	}
	for _, link := range []string{outsideLink, insideLink} {
		if !logs.skipped(t, link) {
			t.Errorf("log does not name the skipped link %s:\n%s", link, logs.String())
		}
	}
}

// DownloadArtifact refuses a link put in place of a discovered file, so the target is never read.
func TestFileSource_DownloadArtifact_RefusesLink(t *testing.T) {
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.log")
	writeTestFile(t, secret)

	root := t.TempDir()
	link := filepath.Join(root, "x.log")
	if err := os.Symlink(secret, link); err != nil {
		t.Skipf("cannot create a symbolic link here: %v", err)
	}

	ctx := context_values.WithExecutionId(context.Background(), "test")
	layout := "%{GREEDYDATA}.log"
	s, err := getFileSource(ctx, t, &FileSourceConfig{
		ArtifactSourceConfigImpl: artifact_source_config.ArtifactSourceConfigImpl{FileLayout: &layout},
		Paths:                    []string{root},
	})
	if err != nil {
		t.Fatalf("failed to get file source")
	}

	err = s.DownloadArtifact(ctx, &types.ArtifactInfo{Name: link})
	if err == nil {
		t.Fatal("DownloadArtifact() accepted a link, want an error")
	}
	if want := "x.log: not a regular file"; err.Error() != want {
		t.Errorf("DownloadArtifact() error = %q, want %q", err.Error(), want)
	}
}

// discover runs discovery over one folder with the given layout and returns the artifacts found.
func discover(t *testing.T, path, layout string) []string {
	t.Helper()
	ctx := context_values.WithExecutionId(context.Background(), "test")
	s, err := getFileSource(ctx, t, &FileSourceConfig{
		ArtifactSourceConfigImpl: artifact_source_config.ArtifactSourceConfigImpl{FileLayout: &layout},
		Paths:                    []string{path},
	})
	if err != nil {
		t.Fatalf("failed to get file source")
	}
	var observer testObserver
	_ = s.AddObserver(&observer)
	if err := s.DiscoverArtifacts(ctx); err != nil {
		t.Fatalf("DiscoverArtifacts() error = %v", err)
	}
	return observer.Artifacts
}

// capturedLogs holds what the default slog logger wrote during a test, one JSON record per line.
type capturedLogs struct {
	bytes.Buffer
}

// skipped reports whether a warning says the entry at path was skipped for not being a regular file.
func (l *capturedLogs) skipped(t *testing.T, path string) bool {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(l.String()), "\n") {
		var record struct {
			Level string `json:"level"`
			Msg   string `json:"msg"`
			Path  string `json:"path"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line is not JSON: %q: %v", line, err)
		}
		if record.Level == "WARN" && strings.Contains(record.Msg, "not a regular file") && record.Path == path {
			return true
		}
	}
	return false
}

// captureLogs sends the default slog logger to a buffer for the rest of the test.
func captureLogs(t *testing.T) *capturedLogs {
	t.Helper()
	logs := &capturedLogs{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}
