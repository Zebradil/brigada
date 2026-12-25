package agent

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/zebradil/brigada/internal/runservice"
)

// With TEST_WORKER set, the test binary is the agent, or its Worker when called like one.
func TestMain(m *testing.M) {
	if scenario := os.Getenv("TEST_WORKER"); scenario != "" {
		if len(os.Args) == 4 && os.Args[1] == "spawnclient" {
			stockWorker(scenario)
		}
		os.Exit(Run("1.2.3"))
	}
	os.Exit(m.Run())
}

// seen is what the fake Worker tells the test on its stdout.
type seen struct {
	Args     []string
	Env      []string
	Runner   string
	Setup    []struct{ Group, Detail string }
	Type     uint32
	Body     []byte
	Blocking bool
	Pipe     bool
	JobFiles int
	Child    int
}

func stockWorker(scenario string) {
	switch scenario {
	case "family":
		family()
	case "orphan":
		orphan()
	}
	in, root := os.NewFile(3, "in"), os.Getenv("RUNNER_ROOT")
	s := seen{Args: os.Args[1:], Env: os.Environ()}
	files, _ := os.ReadDir(os.Getenv("TEST_JOB_DIR"))
	s.JobFiles = len(files)
	flags, _, _ := syscall.Syscall(syscall.SYS_FCNTL, 3, syscall.F_GETFL, 0)
	s.Blocking = flags&syscall.O_NONBLOCK == 0
	var out syscall.Stat_t
	s.Pipe = syscall.Fstat(4, &out) == nil && out.Mode&syscall.S_IFMT == syscall.S_IFIFO
	runner, _ := os.ReadFile(filepath.Join(root, ".runner"))
	s.Runner = string(runner)
	setup, _ := os.ReadFile(filepath.Join(root, ".setup_info"))
	_ = json.Unmarshal(setup, &s.Setup)
	var err error
	if s.Type, s.Body, err = readFrame(in); err != nil {
		os.Exit(1)
	}
	if scenario == "daemon" { // leaves a process behind that keeps stdout open
		daemon := exec.Command("sleep", "20")
		daemon.Stdout = os.Stdout
		if daemon.Start() != nil {
			os.Exit(1)
		}
		s.Child = daemon.Process.Pid
	}
	b, _ := json.Marshal(s)
	fmt.Println(string(b))
	switch scenario {
	case "daemon":
		os.Exit(100)
	case "succeed":
		diag := filepath.Join(root, "_diag")
		_ = os.MkdirAll(diag, 0o700)
		_ = os.WriteFile(filepath.Join(diag, "Worker_20260102-030405-utc.log"),
			[]byte("[2026-01-02 03:04:05Z INFO Worker] Version: 2.338.2\n"), 0o600)
		fmt.Fprintln(os.Stderr, "worker stderr")
		os.Exit(100)
	case "control":
		typ, _, _ := readFrame(in)
		// After a shutdown the Worker finds the job completed and fails, see TestA5_SignalToProcess.
		os.Exit(map[uint32]int{cancelRequest: 103, runnerShutdown: 1}[typ])
	case "crash":
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		time.Sleep(time.Minute) // the signal may take a moment
	}
}

// family starts a child that holds the named pipe open together with the Worker, and waits to be killed.
func family() {
	f, err := os.OpenFile(os.Getenv("TEST_PIPE"), os.O_WRONLY, 0)
	if err != nil {
		os.Exit(1)
	}
	if os.Args[3] == "4" { // the Worker itself
		child := exec.Command(os.Args[0], "spawnclient", "", "child")
		if child.Start() != nil {
			os.Exit(1)
		}
	} else {
		_, _ = fmt.Fprintln(f, "child is up")
	}
	time.Sleep(time.Minute)
	os.Exit(1)
}

// orphan ends with 100 if a daemon it kills disappears, as a step expects that stops one with kill and kill -0.
func orphan() {
	out, err := exec.Command("sh", "-c", "sleep 60 >/dev/null 2>&1 & echo $!").Output()
	pid, _ := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil || pid == 0 || syscall.Kill(pid, syscall.SIGKILL) != nil {
		os.Exit(1)
	}
	for range 100 {
		if syscall.Kill(pid, 0) == syscall.ESRCH {
			os.Exit(100)
		}
		time.Sleep(50 * time.Millisecond)
	}
	os.Exit(101)
}

const (
	token  = "synthetic-job-token"
	envVal = "synthetic-environment-value"

	runnerFile = `{"AgentName":"app-1","workFolder":"_work"}`
	// The padding makes the frame larger than a pipe's buffer.
	jobTemplate = `{"plan":{"planId":"plan-1"},"variables":{"system.runnerGroupName":{"value":"Default"}},"jobId":"job-1","jobDisplayName":"tést 🦀","resources":{"endpoints":[` +
		`{"name":"SystemVssConnection","url":%q,"authorization":{"parameters":{"AccessToken":%q}}}]},"padding":%q}` + "\n"
)

// pod is a job pod with an agent process and a run service.
type pod struct {
	*testing.T
	dir            string
	message        string
	stdout         *bufio.Reader
	stderr         bytes.Buffer
	cmd            *exec.Cmd
	renewals       atomic.Int32
	renewalArrived chan struct{}
	completions    chan string
}

// startPod runs the agent with the Worker of the scenario. renew answers renewals; nil extends the lock.
func startPod(t *testing.T, scenario string, renew http.HandlerFunc, env ...string) *pod {
	t.Helper()
	p := &pod{T: t, dir: t.TempDir(), renewalArrived: make(chan struct{}, 10), completions: make(chan string, 10)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/run/completejob" && r.Header.Get("Authorization") == "Bearer "+token {
			p.completions <- string(body)
			return
		}
		if r.URL.Path != "/run/renewjob" || r.Header.Get("Authorization") != "Bearer "+token ||
			string(body) != `{"jobId":"job-1","planId":"plan-1"}` {
			t.Errorf("unexpected request %s %s", r.URL.Path, body)
		}
		p.renewals.Add(1)
		p.renewalArrived <- struct{}{}
		if renew != nil {
			renew(w, r)
			return
		}
		io.WriteString(w, `{"lockedUntil":"2026-01-02T03:04:05Z"}`)
	}))
	t.Cleanup(server.Close)
	p.message = fmt.Sprintf(jobTemplate, server.URL+"/run", token, strings.Repeat("🦀x", 100_000))
	jobDir := filepath.Join(p.dir, "job")
	if err := os.Mkdir(jobDir, 0o700); err != nil {
		t.Fatal(err)
	}
	p.write("job/"+runservice.MessageFile, p.message)
	p.write("job/"+runservice.RunnerFile, runnerFile)

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	p.cmd = exec.Command(self, "run")
	p.cmd.Env = append(slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return name == "CI" || name == "GITHUB_ACTIONS" || name == "DOTNET_EnableDiagnostics"
	}), "TEST_WORKER="+scenario, "TEST_JOB_DIR="+jobDir, "SOME_SECRET="+envVal, "BRIGADA_JOB_DIR="+jobDir,
		"BRIGADA_WORKER="+self, "RUNNER_ROOT="+filepath.Join(p.dir, "root"),
		"BRIGADA_CANCEL_FILE="+filepath.Join(p.dir, "cancel"), "BRIGADA_TERMINATION_LOG="+filepath.Join(p.dir, "end"),
		"BRIGADA_CGROUP="+filepath.Join(p.dir, "cgroup"))
	p.cmd.Env = append(p.cmd.Env, env...)
	p.cmd.Stderr = &p.stderr
	out, err := p.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	p.stdout = bufio.NewReader(out)
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.cmd.Process.Kill() })
	return p
}

func (p *pod) write(name, text string) {
	p.Helper()
	if err := os.WriteFile(filepath.Join(p.dir, name), []byte(text), 0o600); err != nil {
		p.Fatal(err)
	}
}

// seen waits until the Worker has read its job.
func (p *pod) seen() seen {
	p.Helper()
	line, err := p.stdout.ReadBytes('\n')
	var s seen
	if err != nil || json.Unmarshal(line, &s) != nil {
		p.Fatalf("no line from the Worker: %v", err)
	}
	return s
}

// ends waits for the agent, checks its exit code and termination message, and that nothing leaked (C4), and returns the
// usage.
func (p *pod) ends(code int, want Report) Usage {
	p.Helper()
	_, _ = io.Copy(io.Discard, p.stdout)
	_ = p.cmd.Wait()
	end, err := os.ReadFile(filepath.Join(p.dir, "end"))
	var r Report
	bad := err != nil || json.Unmarshal(end, &r) != nil
	usage := r.Usage
	r.Usage = Usage{}
	if bad || r != want || p.cmd.ProcessState.ExitCode() != code {
		p.Errorf("exit code %d, termination message %s (%v); want %d, %+v\n%s", p.cmd.ProcessState.ExitCode(), end, err,
			code, want, p.stderr.String())
	}
	for _, secret := range []string{token, envVal, "🦀", p.dir} {
		if strings.Contains(p.stderr.String()+string(end), secret) {
			p.Errorf("%q is in the log or the termination message", secret)
		}
	}
	return usage
}

func TestJob(t *testing.T) { // A2, A3, A7, A8, A9, A10, S5
	t.Parallel()
	dir := t.TempDir()
	cgroup(t, dir, idleCgroup())
	p := startPod(t, "succeed", nil, "CI=maybe", "BRIGADA_CGROUP="+dir, "BRIGADA_CPU_REQUEST=1500m",
		"BRIGADA_MEMORY_LIMIT=6Gi", "BRIGADA_SIZE_REASON=history")
	s := p.seen()
	units := make([]uint16, len(s.Body)/2)
	_, _ = binary.Decode(s.Body, binary.LittleEndian, units)
	if s.Type != newJobRequest || string(utf16.Decode(units)) != p.message {
		t.Errorf("frame type %d with %d bytes is not the job message in UTF-16LE", s.Type, len(s.Body))
	}
	if !slices.Equal(s.Args, []string{"spawnclient", "3", "4"}) || !s.Blocking || !s.Pipe {
		t.Errorf("args %q, fd 3 blocking: %v, fd 4 a pipe: %v", s.Args, s.Blocking, s.Pipe)
	}
	if s.JobFiles != 0 {
		t.Errorf("%d job files are left for the steps to read", s.JobFiles)
	}
	if s.Runner != runnerFile {
		t.Errorf(".runner holds %q", s.Runner)
	}
	host, _ := os.Hostname()
	if len(s.Setup) != 1 || s.Setup[0].Group != "Runner" {
		t.Fatalf(".setup_info holds %+v", s.Setup)
	}
	setup := strings.Split(s.Setup[0].Detail, "\n")
	for _, line := range []string{"Runner name: app-1", "Runner group name: Default", "Machine name: " + host,
		"brigada version: 1.2.3", "Architecture: " + runtime.GOARCH, "Memory limit: 6Gi", "Size based on: history",
		fmt.Sprintf("CPU request: 1500m (no limit, %d CPUs visible)", runtime.NumCPU())} {
		if !slices.Contains(setup, line) {
			t.Errorf(".setup_info lacks %q: %q", line, setup)
		}
	}
	for _, kv := range []string{"GITHUB_ACTIONS=true", "CI=maybe", "DOTNET_EnableDiagnostics=0", "SOME_SECRET=" + envVal,
		"RUNNER_ROOT=" + filepath.Join(p.dir, "root")} {
		if !slices.Contains(s.Env, kv) {
			t.Errorf("the Worker's environment lacks %s", kv)
		}
	}
	if slices.ContainsFunc(s.Env, func(kv string) bool { return strings.HasPrefix(kv, "BRIGADA_") }) {
		t.Error("the Worker's environment has BRIGADA_ variables")
	}
	u := p.ends(100, Report{V: 1, WorkerExit: 100, WorkerVersion: "2.338.2"})
	if u.WorkingSetMax != 600 || u.MemoryPeak != 5000 || u.Duration <= 0 || time.Since(u.EndedAt) > time.Minute {
		t.Errorf("usage %+v", u)
	}
	if p.renewals.Load() != 1 || !strings.Contains(p.stderr.String(), "worker stderr\n") {
		t.Errorf("%d renewals, stderr:\n%s", p.renewals.Load(), p.stderr.String())
	}
}

func TestA4_CancelFile(t *testing.T) {
	t.Parallel()
	p := startPod(t, "control", nil)
	p.seen()
	p.write("cancel", "5m0s")
	p.ends(103, Report{V: 1, WorkerExit: 103})
}

func TestA5_SignalToProcess(t *testing.T) {
	t.Parallel()
	for _, sig := range []os.Signal{syscall.SIGTERM, syscall.SIGINT} {
		p := startPod(t, "control", nil)
		p.seen()
		_ = p.cmd.Process.Signal(sig)
		p.ends(102, Report{V: 1, WorkerExit: 1, Reason: shutdownText})
		want := `{"annotations":[{"level":"FAILURE","message":"` + shutdownText + `","title":"brigada"}],` +
			`"billingOwnerId":"","conclusion":"failed","jobId":"job-1","planId":"plan-1"}`
		if got := <-p.completions; got != want {
			t.Errorf("completed with %s, want %s", got, want)
		}
	}
}

func TestA5_SignalDuringFirstRenewal(t *testing.T) {
	t.Parallel()
	p := startPod(t, "succeed", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	<-p.renewalArrived
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	p.ends(1, Report{V: 1, WorkerExit: -1, Reason: "shut down before the Worker started"})
}

func TestA7_WorkerCrashes(t *testing.T) {
	t.Parallel()
	p := startPod(t, "crash", nil)
	p.ends(1, Report{V: 1, WorkerExit: 137, Reason: "the Worker exited with code 137"})
}

func TestA7_WorkerNeverRan(t *testing.T) {
	t.Parallel()
	gone := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, `{"source":"actions-run-service"}`)
	}
	missing := filepath.Join(t.TempDir(), "missing")
	for _, c := range []struct {
		renew       http.HandlerFunc
		env, reason string
	}{
		{gone, "", "could not renew the job's lock: job not found"},
		{nil, "BRIGADA_WORKER=" + missing, "could not start the Worker: no such file or directory"},
		{nil, "BRIGADA_JOB_DIR=" + missing, "could not read the job message: no such file or directory"},
		{nil, "RUNNER_ROOT=/dev/null/root", "could not write the runner settings: not a directory"},
	} {
		p := startPod(t, "succeed", c.renew, c.env)
		p.ends(1, Report{V: 1, WorkerExit: -1, Reason: c.reason})
	}
}

// A process that a step left behind keeps the Worker's stdout open. The agent must not wait for it.
func TestA7_LeftoverProcess(t *testing.T) {
	t.Parallel()
	p := startPod(t, "daemon", nil)
	child := p.seen().Child
	_ = p.cmd.Wait()
	if err := syscall.Kill(child, syscall.SIGKILL); err != nil {
		t.Errorf("the agent ended after the leftover process: %v", err)
	}
	p.ends(100, Report{V: 1, WorkerExit: 100})
}

func TestA1_JobFilesStay(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may delete everything")
	}
	t.Parallel()
	dir := t.TempDir()
	for _, f := range []string{runservice.MessageFile, runservice.RunnerFile} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	p := startPod(t, "succeed", nil, "BRIGADA_JOB_DIR="+dir)
	p.ends(1, Report{V: 1, WorkerExit: -1, Reason: "could not delete the job files: permission denied"})
	if p.renewals.Load() != 0 {
		t.Error("the agent went on")
	}
}

// The kill reaches the Worker's children as well: the named pipe ends only when all of them are gone.
func TestA4_KillsProcessGroup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipe")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	w, err := startWorker(self, append(os.Environ(), "TEST_WORKER=family", "TEST_PIPE="+path), false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.in.Close()
	pipe, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer pipe.Close() //nolint:errcheck
	r := bufio.NewReader(pipe)
	if line, err := r.ReadString('\n'); err != nil {
		t.Fatalf("read %q: %v", line, err)
	}
	w.kill()
	if _, err := r.ReadByte(); err != io.EOF {
		t.Errorf("got %v, want the end of the pipe", err)
	}
	if code := <-w.exited; code != 137 {
		t.Errorf("exit code %d, want 137", code)
	}
}

func TestOSName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "os-release")
	if got := osName(path); got != "" {
		t.Errorf("got %q without the file", got)
	}
	text := "NAME=\"Ubuntu\"\nPRETTY_NAME=\"Ubuntu 24.04.3 LTS\"\nID=ubuntu\n"
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := osName(path); got != "Ubuntu 24.04.3 LTS" {
		t.Errorf("got %q", got)
	}
}

func TestUTF16LE(t *testing.T) {
	want := []byte{'a', 0, 0xe9, 0, 0x3e, 0xd8, 0x80, 0xdd}
	if got := utf16LE([]byte("aé🦀")); !bytes.Equal(got, want) {
		t.Errorf("got % x, want % x", got, want)
	}
}

func TestA8_WorkerVersion(t *testing.T) {
	const line = "[2026-01-02 03:04:05Z INFO Worker] Version: "
	for name, c := range map[string]struct {
		files map[string]string
		want  string
	}{
		"none": {nil, ""},
		"newest with a version": {map[string]string{
			"Worker_20260101-000000-utc.log": line + "2.1.0\n",
			"Worker_20260102-000000-utc.log": "[2026-01-02 03:04:05Z INFO HostContext] No proxy\n" + line + "2.2.0\r\nmore\n",
			"Worker_20260103-000000-utc.log": "the second page of a long log\n",
			"Runner_20260104-000000-utc.log": line + "2.3.0\n",
		}, "2.2.0"},
		"printed by a job": {map[string]string{"Worker_1.log": "Version: 1.2.3\n[x INFO StepsRunner] Version: 1.2.3\n"}, ""},
		"not a version":    {map[string]string{"Worker_1.log": line + "secret\n"}, ""},
		"past 64 KiB":      {map[string]string{"Worker_1.log": strings.Repeat("x\n", 32<<10) + line + "2.1.0\n"}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			// A step can leave this behind. Opening it would block.
			if err := syscall.Mkfifo(filepath.Join(dir, "Worker_9.log"), 0o600); err != nil {
				t.Fatal(err)
			}
			for f, text := range c.files {
				if err := os.WriteFile(filepath.Join(dir, f), []byte(text), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if got := workerVersion(dir); got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}
