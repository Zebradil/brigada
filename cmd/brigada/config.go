package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
	kjson "sigs.k8s.io/json"
	"sigs.k8s.io/yaml"

	"github.com/zebradil/brigada/internal/core"
	"github.com/zebradil/brigada/internal/kube"
	"github.com/zebradil/brigada/internal/sizing"
)

// file is the configuration file. Its fields are described in docs/configuration.md. Quantities stay raw at first,
// because their decoder's errors do not name the field.
type file struct {
	ScaleSet        string   `json:"scaleSet"`
	Repositories    []string `json:"repositories"`
	MaxJobs         int      `json:"maxJobs"`
	Warm            int      `json:"warm"`
	RunnerVersion   string   `json:"runnerVersion"`
	PodStartTimeout string   `json:"podStartTimeout"`
	CredentialsDir  string   `json:"credentialsDir"`
	Listen          string   `json:"listen"`
	Sizing          struct {
		HistoryURL string `json:"historyURL"`
		ImportURL  string `json:"importURL"`
		Default    struct {
			CPU    json.RawMessage `json:"cpu"`
			Memory json.RawMessage `json:"memory"`
		} `json:"default"`
		MemoryByRepository map[string]json.RawMessage `json:"memoryByRepository"`
		MemoryCap          json.RawMessage            `json:"memoryCap"`
		MemoryFactor       float64                    `json:"memoryFactor"`
		OOMFactor          float64                    `json:"oomFactor"`
	} `json:"sizing"`
	PodTemplate json.RawMessage `json:"podTemplate"`
}

// settings is the checked configuration in the form its consumers want.
type settings struct {
	core                   core.Config
	sizing                 sizing.Config
	template               corev1.PodTemplateSpec
	credentialsDir, listen string
}

var (
	repositoryName = regexp.MustCompile(`^[\w.-]+/[\w.-]+$`)
	runnerVersion  = regexp.MustCompile(`^\d+\.\d+\.\d+$`)
)

// parseConfig reads the configuration file's content (C1). It reports all wrong fields at once, each by its path.
func parseConfig(data []byte) (settings, error) {
	f := file{Warm: 1, PodStartTimeout: "30m", CredentialsDir: "/etc/brigada/app", Listen: ":8080"}
	f.Sizing.MemoryCap = json.RawMessage(`"9Gi"`)
	f.Sizing.MemoryFactor, f.Sizing.OOMFactor = sizing.DefaultMemoryFactor, sizing.DefaultOOMFactor
	data, err := yaml.YAMLToJSONStrict(data)
	if err != nil {
		return settings{}, err
	}
	if err := decode(data, &f); err != nil {
		return settings{}, err
	}

	var errs []error
	check := func(ok bool, path, problem string) {
		if !ok {
			errs = append(errs, fmt.Errorf("%s: %s", path, problem))
		}
	}
	quantity := func(path string, raw json.RawMessage) (q resource.Quantity) {
		err := q.UnmarshalJSON(raw)
		check(err == nil && q.Sign() > 0, path, "must be a quantity above zero")
		return q
	}
	repository := func(path, name string, seen map[string]bool) {
		check(repositoryName.MatchString(name), path, "must be owner/name")
		check(!seen[strings.ToLower(name)], path, "names a repository twice")
		seen[strings.ToLower(name)] = true
	}

	check(f.ScaleSet != "" && len(validation.IsValidLabelValue(f.ScaleSet)) == 0, "scaleSet",
		"must be set to a valid value of a Kubernetes label")
	check(len(f.Repositories) > 0, "repositories", "must have at least one entry")
	configured := map[string]bool{}
	for i, name := range f.Repositories {
		repository(fmt.Sprintf("repositories[%d]", i), name, configured)
	}
	check(f.MaxJobs > 0, "maxJobs", "must be at least 1")
	check(f.Warm >= 0, "warm", "must not be negative")
	check(runnerVersion.MatchString(f.RunnerVersion), "runnerVersion", "must be a version such as 2.330.0")
	timeout, err := time.ParseDuration(f.PodStartTimeout)
	check(err == nil && timeout > 0, "podStartTimeout", "must be a duration above zero, such as 30m")

	history, err := url.Parse(f.Sizing.HistoryURL)
	check(f.Sizing.HistoryURL == "" || err == nil && isHTTP(history) && history.RawQuery == "", "sizing.historyURL",
		"must be an http or https URL without a query")
	imports, err := url.Parse(f.Sizing.ImportURL)
	check(f.Sizing.ImportURL == "" || err == nil && isHTTP(imports), "sizing.importURL",
		"must be an http or https URL")
	cpu := quantity("sizing.default.cpu", f.Sizing.Default.CPU)
	memory := quantity("sizing.default.memory", f.Sizing.Default.Memory)
	memoryCap := quantity("sizing.memoryCap", f.Sizing.MemoryCap)
	check(f.Sizing.MemoryFactor >= 1, "sizing.memoryFactor", "must be at least 1")
	check(f.Sizing.OOMFactor > 1, "sizing.oomFactor", "must be above 1")
	limits := map[string]int64{}
	seen := map[string]bool{}
	for name, raw := range f.Sizing.MemoryByRepository {
		path := fmt.Sprintf("sizing.memoryByRepository[%s]", name)
		repository(path, name, seen)
		check(configured[strings.ToLower(name)], path, "is not in repositories")
		q := quantity(path, raw)
		limits[name] = q.Value()
	}

	template, err := kube.ParseTemplate(f.PodTemplate)
	if err != nil {
		// Only this decoder's errors have the field's whole path.
		if better := decode(f.PodTemplate, new(corev1.PodTemplateSpec)); better != nil {
			err = better
		}
		errs = append(errs, fmt.Errorf("podTemplate: %w", err))
	}
	check(len(template.Spec.Containers) > 0 || err != nil, "podTemplate.spec.containers", "must have a container")

	return settings{
		core: core.Config{Repositories: f.Repositories, ScaleSet: f.ScaleSet, MaxJobs: f.MaxJobs, Warm: f.Warm,
			PodStartTimeout: timeout, RunnerVersion: f.RunnerVersion},
		sizing: sizing.Config{HistoryURL: f.Sizing.HistoryURL, ImportURL: f.Sizing.ImportURL,
			DefaultCPU: cpu.AsApproximateFloat64(), DefaultMemory: memory.Value(),
			MemoryLimitByRepository: limits, MemoryCap: memoryCap.Value(),
			MemoryFactor: f.Sizing.MemoryFactor, OOMFactor: f.Sizing.OOMFactor},
		template: template, credentialsDir: f.CredentialsDir, listen: f.Listen,
	}, errors.Join(errs...)
}

// decode reads JSON strictly. Its errors name fields by their path.
func decode(data []byte, into any) error {
	strict, err := kjson.UnmarshalStrict(data, into)
	return errors.Join(append(strict, err)...)
}

func isHTTP(u *url.URL) bool { return (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" }

const privateKeyFile = "github_app_private_key"

type credentials struct {
	appID          string
	installationID int64
	privateKey     string
}

// readCredentials reads the App's credentials (C2). Its errors never quote a file's content.
func readCredentials(dir string) (credentials, error) {
	var errs []error
	read := func(name string) string {
		path := filepath.Join(dir, name)
		b, err := os.ReadFile(path)
		text := strings.TrimSpace(string(b))
		if err == nil && text == "" {
			err = fmt.Errorf("%s is empty", path)
		}
		errs = append(errs, err)
		return text
	}
	c := credentials{appID: read("github_app_id"), privateKey: read(privateKeyFile)}
	const installationFile = "github_app_installation_id"
	if text := read(installationFile); text != "" {
		var err error
		if c.installationID, err = strconv.ParseInt(text, 10, 64); err != nil || c.installationID <= 0 {
			errs = append(errs, fmt.Errorf("%s is not a positive number", filepath.Join(dir, installationFile)))
		}
	}
	return c, errors.Join(errs...)
}
