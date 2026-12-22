package core

import (
	"fmt"
	"reflect"
	"regexp"
	"unsafe"

	"github.com/elastic/go-grok"
	sdkformats "github.com/turbot/tailpipe-plugin-sdk/formats"
	"github.com/turbot/tailpipe-plugin-sdk/mappers"
	"github.com/turbot/tailpipe-plugin-sdk/types"
)

// GrokFormat is the SDK's grok format with one method replaced: GetRegex.
//
// The SDK reads the regular expression out of the grok parser's unexported `re` field with
// reflection and unsafe. It treats the address of that field as the *regexp.Regexp, when the
// field holds a pointer to it, so it reads another type's memory as a Regexp. That corrupts the
// heap and the plugin process dies (a SIGSEGV in the garbage collector) while it answers the
// describe call behind `tailpipe format show`. Until the SDK reads the pointer correctly, this
// plugin registers this type for the `grok` format in its place.
//
// The fields repeat the SDK's, with the same hcl tags: the SDK's config parser rejects an
// embedded SDK type, as it expects every field in the outer struct. Everything else is the SDK's.
type GrokFormat struct {
	Name        string            `hcl:",label"`
	Description string            `hcl:"description,optional"`
	Layout      string            `hcl:"layout"`
	Patterns    map[string]string `hcl:"patterns,optional"`
}

// sdk returns the SDK's grok format holding the same config, for the methods this type does not replace.
func (g *GrokFormat) sdk() *sdkformats.Grok {
	return &sdkformats.Grok{Name: g.Name, Description: g.Description, Layout: g.Layout, Patterns: g.Patterns}
}

func (g *GrokFormat) Validate() error                  { return g.sdk().Validate() }
func (g *GrokFormat) Identifier() string               { return g.sdk().Identifier() }
func (g *GrokFormat) GetName() string                  { return g.Name }
func (g *GrokFormat) SetName(name string)              { g.Name = name }
func (g *GrokFormat) GetDescription() string           { return g.Description }
func (g *GrokFormat) GetProperties() map[string]string { return g.sdk().GetProperties() }

func (g *GrokFormat) GetMapper() (mappers.Mapper[*types.DynamicRow], error) {
	return g.sdk().GetMapper()
}

// GetRegex returns the regular expression the layout compiles to.
func (g *GrokFormat) GetRegex() (string, error) {
	parser := grok.New()
	if err := parser.AddPatterns(g.Patterns); err != nil {
		return "", fmt.Errorf("error adding patterns: %w", err)
	}
	if err := parser.Compile(g.Layout, true); err != nil {
		return "", fmt.Errorf("syntax error compiling layout: %w", err)
	}
	return compiledRegex(parser)
}

// compiledRegex reads the compiled expression out of a grok parser. go-grok keeps it in the
// unexported field `re` and has no accessor for it.
func compiledRegex(parser *grok.Grok) (string, error) {
	field := reflect.ValueOf(parser).Elem().FieldByName("re")
	if !field.IsValid() || !field.CanAddr() {
		return "", fmt.Errorf("could not find the regex field in grok.Grok")
	}
	if field.Type() != reflect.TypeOf((*regexp.Regexp)(nil)) {
		return "", fmt.Errorf("the regex field in grok.Grok is a %s, not a *regexp.Regexp", field.Type())
	}
	// the field holds the pointer: read it through the field's address
	re := *(**regexp.Regexp)(unsafe.Pointer(field.UnsafeAddr()))
	if re == nil {
		return "", fmt.Errorf("the grok parser has not compiled a layout")
	}
	return re.String(), nil
}
