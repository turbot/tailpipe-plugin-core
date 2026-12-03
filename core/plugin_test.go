package core

import (
	"testing"

	"github.com/turbot/tailpipe-plugin-sdk/plugin"
)

// TestConformance runs the SDK's plugin checks that fit this plugin.
//
// It does not call plugin.Validate, because that also runs TestTables, which needs at least
// one table registered at start-up. core has only custom tables, which are registered at run
// time, so TestTables would always find none.
func TestConformance(t *testing.T) {
	p, err := NewPlugin()
	if err != nil {
		t.Fatalf("NewPlugin returned an error: %v", err)
	}

	t.Run("TestIdentifier", func(t *testing.T) {
		plugin.TestIdentifier(t, p)
	})
	t.Run("TestDescribe", func(t *testing.T) {
		plugin.TestDescribe(t, p)
	})
	t.Run("TestSources", func(t *testing.T) {
		plugin.TestSources(t, p)
	})
}
