// Command brigada-agent runs one job in its pod. An init container copies it there with the install command.
package main

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"

	"github.com/zebradil/brigada/internal/agent"
	"github.com/zebradil/brigada/internal/runservice"
)

// version is set by the image build.
var version string

func main() {
	if info, ok := debug.ReadBuildInfo(); ok {
		version = cmp.Or(version, info.Main.Version)
	}
	switch {
	case len(os.Args) == 2 && os.Args[1] == "run":
		os.Exit(agent.Run(version))
	case len(os.Args) == 5 && os.Args[1] == "install":
		if err := install(os.Args[2], os.Args[3], os.Args[4]); err != nil {
			fmt.Fprintln(os.Stderr, "brigada-agent: install:", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "usage: brigada-agent install <bin dir> <secret dir> <job dir> | run")
		os.Exit(2)
	}
}

// install copies this program to bin/brigada-agent and the job's files from the Secret's directory to jobDir.
func install(bin, secret, jobDir string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	// The agent runs as another user and has to delete the files. A memory volume's own directory is sticky, which would
	// forbid that, so they go into one that is not.
	if err := errors.Join(os.MkdirAll(jobDir, 0o777), os.Chmod(jobDir, 0o777)); err != nil {
		return err
	}
	return errors.Join(
		copyFile(self, filepath.Join(bin, "brigada-agent"), 0o755),
		copyFile(filepath.Join(secret, runservice.MessageFile), filepath.Join(jobDir, runservice.MessageFile), 0o444),
		copyFile(filepath.Join(secret, runservice.RunnerFile), filepath.Join(jobDir, runservice.RunnerFile), 0o444))
}

// copyFile replaces to by rename, so that nobody sees a partial file and a repeated installation works.
func copyFile(from, to string, mode os.FileMode) error {
	src, err := os.Open(from)
	if err != nil {
		return err
	}
	defer src.Close() //nolint:errcheck
	tmp, err := os.CreateTemp(filepath.Dir(to), ".install-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) //nolint:errcheck // gone after the rename
	_, err = io.Copy(tmp, src)
	if err = errors.Join(err, tmp.Chmod(mode), tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), to)
}
