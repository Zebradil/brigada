package agent

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// writeSetupInfo writes the file whose text the Worker prints at the top of the job's log (actions/runner,
// JobExtension.cs). Without the runner's credentials, which the pod must not hold, the Worker names no runner itself.
// The logs of public repositories are public, so details of the cluster, such as the node's name, stay out.
func writeSetupInfo(root, version, runnerName, runnerGroup string) error {
	host, _ := os.Hostname()
	kernel, _ := os.ReadFile("/proc/sys/kernel/osrelease")
	var lines []string
	add := func(name, value, suffix string) {
		if value != "" {
			lines = append(lines, name+": "+value+suffix)
		}
	}
	add("Runner name", runnerName, "")
	add("Runner group name", runnerGroup, "")
	add("Machine name", host, "")
	add("brigada version", version, "")
	add("OS", cmp.Or(osName("/etc/os-release"), runtime.GOOS), "")
	add("Kernel", strings.TrimSpace(string(kernel)), "")
	add("Architecture", runtime.GOARCH, "")
	add("CPU request", os.Getenv("BRIGADA_CPU_REQUEST"), fmt.Sprintf(" (no limit, %d CPUs visible)", runtime.NumCPU()))
	add("Memory limit", os.Getenv("BRIGADA_MEMORY_LIMIT"), "")
	add("Size based on", os.Getenv("BRIGADA_SIZE_REASON"), "")
	b, err := json.Marshal([]map[string]string{{"group": "Runner", "detail": strings.Join(lines, "\n")}})
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, ".setup_info"), b, 0o600)
}

// osName returns PRETTY_NAME of an os-release file, or "".
func osName(path string) string {
	b, _ := os.ReadFile(path)
	for line := range strings.Lines(string(b)) {
		if v, ok := strings.CutPrefix(line, "PRETTY_NAME="); ok {
			return strings.Trim(strings.TrimSpace(v), `"'`)
		}
	}
	return ""
}
