package agent_test

import (
	"reflect"
	"testing"

	"github.com/zebradil/brigada/internal/agent"
	"github.com/zebradil/brigada/internal/core"
)

func TestA8_ReportMatchesCore(t *testing.T) {
	ours, theirs := reflect.TypeFor[agent.Report](), reflect.TypeFor[core.Report]()
	if ours.NumField() != theirs.NumField() {
		t.Fatalf("%d fields, core has %d", ours.NumField(), theirs.NumField())
	}
	for i := range ours.NumField() {
		a, b := ours.Field(i), theirs.Field(i)
		if a.Name != b.Name || a.Type != b.Type || a.Tag != b.Tag {
			t.Errorf("field %s %s %q, core has %s %s %q", a.Name, a.Type, a.Tag, b.Name, b.Type, b.Tag)
		}
	}
}
