package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/zebradil/brigada/internal/runservice"
)

func TestInstall(t *testing.T) {
	bin, secret, jobDir := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "files")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if install(bin, secret, jobDir) == nil {
		t.Error("no error without the job's files")
	}
	for f, text := range map[string]string{runservice.MessageFile: "the message", runservice.RunnerFile: "the runner"} {
		if err := os.WriteFile(filepath.Join(secret, f), []byte(text), 0o400); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 { // the kubelet may run an init container again
		if err := install(bin, secret, jobDir); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		from, to string
		mode     os.FileMode
	}{
		{self, filepath.Join(bin, "brigada-agent"), 0o755},
		{filepath.Join(secret, runservice.MessageFile), filepath.Join(jobDir, runservice.MessageFile), 0o444},
		{filepath.Join(secret, runservice.RunnerFile), filepath.Join(jobDir, runservice.RunnerFile), 0o444},
	} {
		want, err1 := os.ReadFile(c.from)
		got, err2 := os.ReadFile(c.to)
		if err1 != nil || err2 != nil || !bytes.Equal(got, want) {
			t.Errorf("%s differs: %d and %d bytes, errors %v, %v", c.to, len(got), len(want), err1, err2)
		}
		if info, err := os.Stat(c.to); err != nil || info.Mode() != c.mode {
			t.Errorf("%s: %v, error %v; want mode %v", c.to, info, err, c.mode)
		}
	}
	// Another user deletes the files, so everyone may write and the sticky bit is not set.
	if info, err := os.Stat(jobDir); err != nil || info.Mode() != os.ModeDir|0o777 {
		t.Errorf("job directory: %v, error %v", info, err)
	}
	for dir, want := range map[string]int{bin: 1, jobDir: 2} {
		if entries, _ := os.ReadDir(dir); len(entries) != want {
			t.Errorf("%d files in %s, want %d", len(entries), dir, want)
		}
	}
}
