package core

import (
	"context"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/turbot/tailpipe-plugin-sdk/grpc/proto"
)

const grokLayout = "%{TIMESTAMP_ISO8601:ts} %{LOGLEVEL:level} %{GREEDYDATA:msg}"

// formatData builds the format the CLI sends to describe: the block's body as hcl, its type
// in the target and its name. A grok layout is a template in hcl, so its `%{` is written `%%{`.
func formatData(formatType, name, body string) *proto.FormatData {
	return &proto.FormatData{
		Name: name,
		Config: &proto.ConfigData{
			Target: "format." + formatType,
			Hcl:    []byte(body),
			Range:  &proto.Range{Start: &proto.Pos{Line: 1}, End: &proto.Pos{Line: 1}},
		},
	}
}

func grokData(name, layout string) *proto.FormatData {
	return formatData("grok", name, "layout = \""+strings.ReplaceAll(layout, "%{", "%%{")+"\"\n")
}

func describe(t *testing.T, formats ...*proto.FormatData) *proto.DescribeResponse {
	t.Helper()
	p, err := NewPlugin()
	if err != nil {
		t.Fatalf("NewPlugin returned an error: %v", err)
	}
	resp, err := p.Describe(context.Background(), &proto.DescribeRequest{CustomFormats: formats})
	if err != nil {
		t.Fatalf("Describe returned an error: %v", err)
	}
	// the crash this guards against was heap corruption that the garbage collector found: make it run
	runtime.GC()
	return resp
}

// A custom grok format is described with its type, name, layout and the regex the layout compiles to.
func TestDescribeCustomGrokFormat(t *testing.T) {
	resp := describe(t, grokData("app", grokLayout))

	got, ok := resp.CustomFormats["grok.app"]
	if !ok {
		t.Fatalf("grok.app is not in the described formats: %v", resp.CustomFormats)
	}
	if got.Type != "grok" || got.Name != "app" {
		t.Errorf("type and name = %q, %q; want grok, app", got.Type, got.Name)
	}
	if got.Properties["layout"] != grokLayout {
		t.Errorf("layout = %q; want %q", got.Properties["layout"], grokLayout)
	}

	// the regex is the layout compiled: it must be one that parses a line of the layout
	re, err := regexp.Compile(got.Regex)
	if err != nil {
		t.Fatalf("regex %q does not compile: %v", got.Regex, err)
	}
	m := re.FindStringSubmatch("2024-05-01T10:20:30Z ERROR disk is full")
	if m == nil {
		t.Fatalf("regex %q does not match a line of the layout", got.Regex)
	}
	for i, want := range map[string]string{"ts": "2024-05-01T10:20:30Z", "level": "ERROR", "msg": "disk is full"} {
		if g := m[re.SubexpIndex(i)]; g != want {
			t.Errorf("group %s = %q; want %q", i, g, want)
		}
	}
}

// Custom patterns are used by the layout, and the format still maps lines when collecting.
func TestDescribeCustomGrokFormatWithPatterns(t *testing.T) {
	resp := describe(t, formatData("grok", "app", "layout = \"%%{CODE:code} %%{GREEDYDATA:msg}\"\npatterns = {\n  CODE = \"[A-Z]{3}-[0-9]+\"\n}\n"))

	got := resp.CustomFormats["grok.app"]
	if got == nil {
		t.Fatalf("grok.app is not in the described formats: %v", resp.CustomFormats)
	}
	if !regexp.MustCompile(got.Regex).MatchString("ABC-123 something") {
		t.Errorf("regex %q does not match a line using the custom pattern", got.Regex)
	}
	if got.Properties["pattern: CODE"] != "[A-Z]{3}-[0-9]+" {
		t.Errorf("properties = %v; want the CODE pattern listed", got.Properties)
	}
}

// A layout that does not compile is reported in the description, never by ending the process.
func TestDescribeCustomGrokFormatBadLayout(t *testing.T) {
	resp := describe(t, grokData("bad", "%{NO_SUCH_PATTERN:x} %{GREEDYDATA:msg}"))

	got := resp.CustomFormats["grok.bad"]
	if got == nil {
		t.Fatalf("grok.bad is not in the described formats: %v", resp.CustomFormats)
	}
	if !strings.Contains(got.Regex, "failed to convert pattern to regex") {
		t.Errorf("regex = %q; want it to say the layout could not be converted", got.Regex)
	}
}

// After a grok format is described, the same plugin process describes other formats, one request
// each as `tailpipe format show` makes them: another grok format, a regex format and the first
// one again.
func TestDescribeAfterGrokFormat(t *testing.T) {
	p, err := NewPlugin()
	if err != nil {
		t.Fatalf("NewPlugin returned an error: %v", err)
	}
	steps := []struct {
		full, layout string
		data         *proto.FormatData
	}{
		{"grok.app", grokLayout, grokData("app", grokLayout)},
		{"regex.lines", "^(?P<msg>.*)$", formatData("regex", "lines", "layout = \"^(?P<msg>.*)$\"\n")},
		{"grok.other", "%{WORD:word}", grokData("other", "%{WORD:word}")},
		{"grok.app", grokLayout, grokData("app", grokLayout)},
	}
	for _, step := range steps {
		resp, err := p.Describe(context.Background(), &proto.DescribeRequest{CustomFormats: []*proto.FormatData{step.data}})
		if err != nil {
			t.Fatalf("describing %s returned an error: %v", step.full, err)
		}
		// the crash was heap corruption that the garbage collector found: make it run each time
		runtime.GC()
		got := resp.CustomFormats[step.full]
		if got == nil {
			t.Fatalf("%s is not in the described formats: %v", step.full, resp.CustomFormats)
		}
		if got.Properties["layout"] != step.layout {
			t.Errorf("%s layout = %q; want %q", step.full, got.Properties["layout"], step.layout)
		}
		if _, ok := resp.FormatsPresets["jsonl.default"]; !ok {
			t.Errorf("describing %s: presets = %v; want jsonl.default", step.full, resp.FormatsPresets)
		}
	}
}

// The grok format still builds the mapper the collection uses.
func TestGrokFormatMapper(t *testing.T) {
	g := &GrokFormat{Name: "app", Layout: grokLayout}
	if g.Identifier() != "grok" {
		t.Errorf("identifier = %q; want grok", g.Identifier())
	}
	if _, err := g.GetMapper(); err != nil {
		t.Errorf("GetMapper returned an error: %v", err)
	}
	if _, err := (&GrokFormat{Name: "bad", Layout: "%{NO_SUCH_PATTERN:x}"}).GetMapper(); err == nil {
		t.Errorf("GetMapper for an unknown pattern returned no error")
	}
}
