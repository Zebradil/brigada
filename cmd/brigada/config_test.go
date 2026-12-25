package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zebradil/brigada/internal/core"
	"github.com/zebradil/brigada/internal/sizing"
)

// example returns the complete configuration from the documentation.
func example(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("../../docs/configuration.md")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(string(b), "## Example\n\n```yaml\n")
	text, _, ok := strings.Cut(rest, "```\n")
	if !ok {
		t.Fatal("no example in docs/configuration.md")
	}
	return text
}

func TestC1_Example(t *testing.T) {
	s, err := parseConfig([]byte(example(t)))
	if err != nil {
		t.Fatal(err)
	}
	wantCore := core.Config{Repositories: []string{"octo/app", "octo/website"}, ScaleSet: "my-runners", MaxJobs: 10,
		Warm: 1, PodStartTimeout: 30 * time.Minute, RunnerVersion: "2.330.0"}
	if !reflect.DeepEqual(s.core, wantCore) {
		t.Errorf("core: %+v", s.core)
	}
	wantSizing := sizing.Config{HistoryURL: "http://metrics.example.com:8428",
		ImportURL:  "http://metrics.example.com:8428/api/v1/import/prometheus",
		DefaultCPU: 0.5, DefaultMemory: 2 << 30, MemoryCap: 9 << 30, MemoryFactor: 1.25, OOMFactor: 2,
		MemoryLimitByRepository: map[string]int64{"octo/app": 4 << 30}}
	if !reflect.DeepEqual(s.sizing, wantSizing) {
		t.Errorf("sizing: %+v", s.sizing)
	}
	if s.template.Labels["app"] != "ci-job" || s.template.Spec.Containers[0].Name != "runner" {
		t.Errorf("template: %+v", s.template)
	}
	if s.credentialsDir != "/etc/brigada/app" || s.listen != ":8080" {
		t.Errorf("credentialsDir %q, listen %q", s.credentialsDir, s.listen)
	}
}

const minimal = `
scaleSet: set-a
repositories: [octo/demo]
maxJobs: 2
runnerVersion: 2.330.0
sizing: {default: {cpu: 1, memory: 1Gi}}
podTemplate: {spec: {containers: [{name: runner, image: worker}]}}
`

func TestC1_Defaults(t *testing.T) {
	s, err := parseConfig([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if s.core.Warm != 1 || s.core.PodStartTimeout != 30*time.Minute || s.credentialsDir != "/etc/brigada/app" ||
		s.listen != ":8080" || s.sizing.MemoryCap != 9<<30 || s.sizing.MemoryFactor != 1.25 ||
		s.sizing.OOMFactor != 2 || s.sizing.HistoryURL != "" || s.sizing.ImportURL != "" {
		t.Errorf("%+v", s)
	}
	otherCase := strings.Replace(minimal, "sizing: {", "sizing: {memoryByRepository: {Octo/Demo: 2Gi}, ", 1)
	if _, err := parseConfig([]byte(otherCase)); err != nil {
		t.Error(err)
	}
	factors := strings.Replace(minimal, "sizing: {", "sizing: {memoryFactor: 1.5, oomFactor: 3, ", 1)
	if s, err = parseConfig([]byte(factors)); err != nil || s.sizing.MemoryFactor != 1.5 || s.sizing.OOMFactor != 3 {
		t.Errorf("factors 1.5 and 3 give %v and %v, %v", s.sizing.MemoryFactor, s.sizing.OOMFactor, err)
	}
	if s, err = parseConfig([]byte(minimal + "warm: 0\n")); err != nil || s.core.Warm != 0 {
		t.Errorf("warm: 0 gives %d, %v", s.core.Warm, err)
	}
}

func TestC1_ErrorsNameTheField(t *testing.T) {
	_, err := parseConfig(nil)
	for _, field := range []string{"scaleSet", "repositories", "maxJobs", "runnerVersion", "sizing.default.cpu",
		"sizing.default.memory", "podTemplate.spec.containers"} {
		if err == nil || !strings.Contains(err.Error(), field+": ") {
			t.Errorf("empty file: %s is not reported in %v", field, err)
		}
	}

	for _, test := range []struct{ old, new, want string }{
		{"scaleSet: set-a", "scaleSet: a/b", "scaleSet: "},
		{"[octo/demo]", "[octo/demo, octo]", "repositories[1]: "},
		{"[octo/demo]", "[octo/demo, Octo/Demo]", "repositories[1]: "},
		{"[octo/demo]", "octo/demo", "repositories"},
		{"maxJobs: 2", "maxJobs: many", "maxJobs"},
		{"maxJobs: 2", "maxJobs: -1", "maxJobs: "},
		{"maxJobs: 2", "maxjobs: 2", `"maxjobs"`},
		{"maxJobs: 2", "maxJobs: 2\nmaxJobs: 3", `"maxJobs"`},
		{"maxJobs: 2", "maxJobs: 2\nwarm: -1", "warm: "},
		{"maxJobs: 2", "maxJobs: 2\npodStartTimeout: 30", "podStartTimeout"},
		{"maxJobs: 2", "maxJobs: 2\npodStartTimeout: 30min", "podStartTimeout: "},
		{"maxJobs: 2", "maxJobs: 2\npodStartTimeout: 0s", "podStartTimeout: "},
		{"2.330.0", "latest", "runnerVersion: "},
		{"cpu: 1,", "cpu: one,", "sizing.default.cpu: "},
		{"cpu: 1,", "cpu: 0,", "sizing.default.cpu: "},
		{"memory: 1Gi", "memory: [1Gi]", "sizing.default.memory: "},
		{"memory: 1Gi", "memory: 1Gi, disk: 1Gi", `"sizing.default.disk"`},
		{"sizing: {", "sizing: {memoryCap: -1, ", "sizing.memoryCap: "},
		{"sizing: {", "sizing: {memoryFactor: 0.9, ", "sizing.memoryFactor: "},
		{"sizing: {", "sizing: {memoryFactor: 0, ", "sizing.memoryFactor: "},
		{"sizing: {", "sizing: {memoryFactor: lots, ", "sizing.memoryFactor"},
		{"sizing: {", "sizing: {oomFactor: 1, ", "sizing.oomFactor: "},
		{"sizing: {", "sizing: {memoryByRepository: {octo/demo: lots}, ", "sizing.memoryByRepository[octo/demo]: "},
		{"sizing: {", "sizing: {memoryByRepository: {demo: 1Gi}, ", "sizing.memoryByRepository[demo]: "},
		{"sizing: {", "sizing: {memoryByRepository: {octo/dmo: 1Gi}, ",
			"sizing.memoryByRepository[octo/dmo]: is not in repositories"},
		{"sizing: {", "sizing: {historyURL: 'metrics:8428', ", "sizing.historyURL: "},
		{"sizing: {", "sizing: {historyURL: 'http://metrics/?a=b', ", "sizing.historyURL: "},
		{"sizing: {", "sizing: {importURL: /import, ", "sizing.importURL: "},
		{"image: worker", "imagee: worker", `podTemplate: unknown field "spec.containers[0].imagee"`},
		{"image: worker", "image: [worker]", "podTemplate: "},
		{"image: worker", "resources: {limits: {memory: lots}}", "podTemplate: "},
	} {
		text := strings.Replace(minimal, test.old, test.new, 1)
		if _, err := parseConfig([]byte(text)); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: want an error with %s, got %v", test.new, test.want, err)
		}
	}
}

func TestC2_Credentials(t *testing.T) {
	dir := t.TempDir()
	write := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	_, err := readCredentials(dir)
	for _, name := range []string{"github_app_id", "github_app_installation_id", "github_app_private_key"} {
		if err == nil || !strings.Contains(err.Error(), filepath.Join(dir, name)) {
			t.Errorf("missing %s is not reported in %v", name, err)
		}
	}

	write("github_app_id", "17\n")
	write("github_app_installation_id", "42\n")
	write("github_app_private_key", "key\n")
	if c, err := readCredentials(dir); err != nil || c != (credentials{"17", 42, "key"}) {
		t.Errorf("%+v, %v", c, err)
	}

	write("github_app_installation_id", "s3cret")
	write("github_app_private_key", " \n")
	_, err = readCredentials(dir)
	if err == nil || strings.Contains(err.Error(), "s3cret") ||
		!strings.Contains(err.Error(), "github_app_installation_id is not") ||
		!strings.Contains(err.Error(), "github_app_private_key is empty") {
		t.Errorf("got %v", err)
	}
}
