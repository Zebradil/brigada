package agent_test

import (
	"reflect"
	"testing"

	"github.com/zebradil/brigada/internal/agent"
	"github.com/zebradil/brigada/internal/core"
)

func TestA8_ReportMatchesCore(t *testing.T) {
	match(t, reflect.TypeFor[agent.Report](), reflect.TypeFor[core.Report]())
	match(t, reflect.TypeFor[agent.Usage](), reflect.TypeFor[core.Measurement]())
}

func match(t *testing.T, ours, theirs reflect.Type) {
	t.Helper()
	if ours.NumField() != theirs.NumField() {
		t.Fatalf("%d fields, core has %d", ours.NumField(), theirs.NumField())
	}
	for i := range ours.NumField() {
		a, b := ours.Field(i), theirs.Field(i)
		usage := a.Type == reflect.TypeFor[agent.Usage]() && b.Type == reflect.TypeFor[core.Measurement]()
		if a.Name != b.Name || a.Type != b.Type && !usage || a.Tag != b.Tag {
			t.Errorf("field %s %s %q, core has %s %s %q", a.Name, a.Type, a.Tag, b.Name, b.Type, b.Tag)
		}
	}
}
