package agent

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"unicode/utf16"
)

// Frame types on the Worker's pipe (actions/runner, ProcessChannel.cs).
const (
	newJobRequest  = 1
	cancelRequest  = 2
	runnerShutdown = 3
)

// process is a running Worker.
type process struct {
	in     io.WriteCloser
	exited <-chan int // gets the exit code, 128 + the number for a signal
	kill   func()     // the whole process group
}

// startWorker starts the Worker. With reap it takes over the duty of PID 1 to collect orphans; the caller must not have
// other children then.
func startWorker(path string, env []string, reap bool) (*process, error) {
	toWorker, in, err1 := os.Pipe()
	fromWorker, out, err2 := os.Pipe()
	if err := errors.Join(err1, err2); err != nil {
		return nil, err
	}
	defer toWorker.Close() //nolint:errcheck
	defer out.Close()      //nolint:errcheck
	cmd := exec.Command(path, "spawnclient", "3", "4")
	cmd.ExtraFiles = []*os.File{toWorker, out}
	cmd.Env = env
	// As files, not writers: Wait must not wait for job processes that inherited them.
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.SysProcAttr = sysProcAttr()
	// Pdeathsig fires when the thread that started the Worker ends. The caller's goroutine keeps it from now on.
	runtime.LockOSThread()
	if err := cmd.Start(); err != nil {
		in.Close()         //nolint:errcheck
		fromWorker.Close() //nolint:errcheck
		return nil, err
	}
	exited := make(chan int, 1)
	go func() {
		status := wait(cmd, reap)
		fromWorker.Close() //nolint:errcheck // the Worker insists on this pipe but never writes to it
		code := status.ExitStatus()
		if status.Signaled() {
			code = 128 + int(status.Signal())
		}
		exited <- code
	}()
	return &process{in, exited, func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }}, nil
}

// wait returns how the Worker ended. With reap, one loop collects every child: a zombie would look alive to a step that
// waits for its daemon to end. Nothing else waits for children, so nobody can take the Worker's status away.
func wait(cmd *exec.Cmd, reap bool) syscall.WaitStatus {
	if !reap {
		_ = cmd.Wait() // the status says it all
		return cmd.ProcessState.Sys().(syscall.WaitStatus)
	}
	for {
		var status syscall.WaitStatus
		if pid, err := syscall.Wait4(-1, &status, 0, nil); pid == cmd.Process.Pid || err == syscall.ECHILD {
			return status
		}
	}
}

// workerEnv is what the Listener would give the Worker. Of duplicates, the last one counts.
func workerEnv(environ []string, root string) []string {
	// Job steps can write to the Worker's .NET diagnostic socket and could ask it for a memory dump (ADR 5).
	env := []string{"GITHUB_ACTIONS=true", "CI=true", "DOTNET_EnableDiagnostics=0"}
	for _, kv := range environ {
		if !strings.HasPrefix(kv, "BRIGADA_") {
			env = append(env, kv)
		}
	}
	return append(env, "RUNNER_ROOT="+root)
}

// writeFrame writes the type, the body's length in bytes and the body (actions/runner, StreamString.cs).
func writeFrame(w io.Writer, typ uint32, body []byte) error {
	b := binary.LittleEndian.AppendUint32(nil, typ)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(body)))
	_, err := w.Write(append(b, body...))
	return err
}

func utf16LE(utf8 []byte) []byte {
	var b []byte
	for _, u := range utf16.Encode([]rune(string(utf8))) {
		b = binary.LittleEndian.AppendUint16(b, u)
	}
	return b
}

// The line is written by Runner.Worker/Program.cs behind the header of Runner.Common/HostTraceListener.cs.
var versionLine = regexp.MustCompile(`(?m)^\[[^\]\n]+ INFO Worker\] Version: (\d{1,9}(?:\.\d{1,9}){2,3})\r?$`)

// workerVersion returns the version in the Worker's newest trace log that has one: a long log goes on in a new file,
// without it. The names contain the time.
func workerVersion(diag string) string {
	entries, _ := os.ReadDir(diag) // sorted by name
	for _, e := range slices.Backward(entries) {
		if !strings.HasPrefix(e.Name(), "Worker_") || !strings.HasSuffix(e.Name(), ".log") || !e.Type().IsRegular() {
			continue
		}
		f, err := os.Open(filepath.Join(diag, e.Name()))
		if err != nil {
			continue
		}
		head, _ := io.ReadAll(io.LimitReader(f, 64<<10))
		f.Close() //nolint:errcheck
		if m := versionLine.FindSubmatch(head); m != nil {
			return string(m[1])
		}
	}
	return ""
}
