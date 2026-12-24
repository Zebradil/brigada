package agent

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/zebradil/brigada/internal/runservice"
)

// sim runs an agent with a fake clock, run service and Worker. Times count from the start.
type sim struct {
	*testing.T
	a       *agent
	signals chan os.Signal
	begin   time.Time
	renewed []time.Duration
	started bool
	pipe    net.Conn // the Worker's end
	exited  chan int
	killed  time.Duration
	report  chan Report
}

// simulate starts the agent. renew answers renewals, noted in s.renewed; nil always succeeds.
func simulate(t *testing.T, renew func(ctx context.Context, s *sim) error, test func(s *sim)) {
	t.Helper()
	cancelFile := filepath.Join(t.TempDir(), "cancel")
	synctest.Test(t, func(t *testing.T) {
		s := &sim{T: t, signals: make(chan os.Signal, 1), begin: time.Now(), exited: make(chan int, 2),
			report: make(chan Report, 1)}
		var agentEnd net.Conn
		s.pipe, agentEnd = net.Pipe()
		s.a = &agent{
			log: slog.New(slog.DiscardHandler), job: []byte("the job"), cancelFile: cancelFile, signals: s.signals,
			renew: func(ctx context.Context) error {
				s.renewed = append(s.renewed, s.now())
				if renew == nil {
					return nil
				}
				return renew(ctx, s)
			},
			start: func() (*process, error) {
				s.started = true
				return &process{agentEnd, s.exited, func() { s.killed = s.now(); s.exited <- 137 }}, nil
			},
		}
		go func() { s.report <- s.a.run(t.Context()) }()
		test(s)
	})
}

func (s *sim) now() time.Duration { return time.Since(s.begin) }

func (s *sim) cancel(text string) {
	if err := os.WriteFile(s.a.cancelFile, []byte(text), 0o600); err != nil {
		s.Fatal(err)
	}
}

// frame waits for the Worker's next frame.
func (s *sim) frame(typ uint32, body string) {
	s.Helper()
	gotType, got, err := readFrame(s.pipe)
	if err != nil || gotType != typ || string(got) != body {
		s.Fatalf("frame %d %q, error %v; want %d %q", gotType, got, err, typ, body)
	}
}

// noFrame checks that the agent sends nothing more until it closes the pipe.
func (s *sim) noFrame() {
	s.Helper()
	if b, err := io.ReadAll(s.pipe); err != nil || len(b) > 0 {
		s.Fatalf("got % x, error %v; want no further frame", b, err)
	}
}

// ends waits for the report.
func (s *sim) ends(workerExit int, reason string) {
	s.Helper()
	r := <-s.report
	if r.V != 1 || r.WorkerExit != workerExit || !strings.Contains(r.Reason, reason) ||
		(reason == "") != (r.Reason == "") {
		s.Fatalf("report %+v, want exit %d and reason %q", r, workerExit, reason)
	}
}

func readFrame(r io.Reader) (uint32, []byte, error) {
	var head [8]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return 0, nil, err
	}
	body := make([]byte, binary.LittleEndian.Uint32(head[4:]))
	_, err := io.ReadFull(r, body)
	return binary.LittleEndian.Uint32(head[:]), body, err
}

var errServer = &runservice.StatusError{Op: "renewjob", Code: 500}

func TestA1_FirstRenewal(t *testing.T) {
	t.Run("fifth try succeeds", func(t *testing.T) {
		simulate(t, func(_ context.Context, s *sim) error {
			if len(s.renewed) < 5 {
				return errServer
			}
			return nil
		}, func(s *sim) {
			s.frame(newJobRequest, "the job")
			if s.now() != 40*time.Second {
				t.Errorf("Worker got its job after %s, want 40s", s.now())
			}
			s.exited <- 100
			s.ends(100, "")
		})
	})
	t.Run("all tries fail", func(t *testing.T) {
		simulate(t, func(context.Context, *sim) error { return errServer }, func(s *sim) {
			s.ends(neverRan, "could not renew the job's lock: renewjob: HTTP 500")
			if len(s.renewed) != 5 || s.now() != 40*time.Second || s.started {
				t.Errorf("renewals at %v, ended after %s, Worker started: %v", s.renewed, s.now(), s.started)
			}
		})
	})
	t.Run("job is over", func(t *testing.T) {
		simulate(t, func(context.Context, *sim) error { return runservice.ErrNotFound }, func(s *sim) {
			s.ends(neverRan, "job not found")
			if len(s.renewed) != 1 || s.started {
				t.Errorf("renewals at %v, Worker started: %v", s.renewed, s.started)
			}
		})
	})
}

func TestA1_KeepsRenewing(t *testing.T) {
	simulate(t, func(_ context.Context, s *sim) error {
		if n := len(s.renewed); n == 3 || n == 4 {
			return errServer
		}
		return nil
	}, func(s *sim) {
		s.frame(newJobRequest, "the job")
		time.Sleep(201 * time.Second)
		s.exited <- 102
		s.ends(102, "")
		want := []time.Duration{0, 60e9, 120e9, 130e9, 140e9, 200e9}
		if !slices.Equal(s.renewed, want) {
			t.Errorf("renewals at %v, want %v", s.renewed, want)
		}
	})
}

func TestStopBeforeWorker(t *testing.T) {
	// The renewal hangs until the agent gives it up.
	hang := func(ctx context.Context, _ *sim) error { <-ctx.Done(); return ctx.Err() }
	for name, c := range map[string]struct {
		stop   func(s *sim)
		reason string
	}{
		"A4 cancel": {func(s *sim) { s.cancel("5m0s") }, "cancelled before the Worker started"},
		"A5 signal": {func(s *sim) { s.signals <- syscall.SIGTERM }, "shut down before the Worker started"},
		"A5 cancel and signal": {func(s *sim) {
			s.cancel("5m0s")
			s.signals <- syscall.SIGTERM
		}, "cancelled before the Worker started"},
	} {
		t.Run(name, func(t *testing.T) {
			simulate(t, hang, func(s *sim) {
				time.Sleep(2500 * time.Millisecond)
				c.stop(s)
				s.ends(neverRan, c.reason)
				if s.started || s.now() > 3*time.Second {
					t.Errorf("ended after %s, Worker started: %v", s.now(), s.started)
				}
			})
		})
	}
	t.Run("A4 cancel during the last renewal", func(t *testing.T) {
		simulate(t, func(_ context.Context, s *sim) error { s.cancel("5m0s"); return nil }, func(s *sim) {
			s.ends(neverRan, "cancelled before the Worker started")
		})
	})
}

func TestA2_WorkerDoesNotRead(t *testing.T) {
	simulate(t, nil, func(s *sim) {
		s.ends(137, "did not take its job within 30 seconds")
		if s.killed != 30*time.Second {
			t.Errorf("killed after %s, want 30s", s.killed)
		}
	})
}

func TestA4_CancelWhileJobFrameWaits(t *testing.T) {
	simulate(t, nil, func(s *sim) {
		time.Sleep(4500 * time.Millisecond)
		s.cancel("1m0s")
		time.Sleep(15500 * time.Millisecond)
		s.frame(newJobRequest, "the job")
		s.frame(cancelRequest, "")
		s.noFrame()
		s.ends(137, "cancel timeout")
		if s.killed != 50*time.Second {
			t.Errorf("killed after %s, want the cancel at 5s + 45s", s.killed)
		}
	})
}

func TestA4_Cancel(t *testing.T) {
	for text, limit := range map[string]time.Duration{
		"5m0s\n": 285 * time.Second,
		"10s":    45 * time.Second,
		"soon":   45 * time.Second,
	} {
		t.Run(strings.TrimSpace(text), func(t *testing.T) {
			simulate(t, nil, func(s *sim) {
				s.cancel("\n") // empty: no cancel
				s.frame(newJobRequest, "the job")
				time.Sleep(99500 * time.Millisecond)
				s.cancel(text)
				s.frame(cancelRequest, "")
				if s.now() != 100*time.Second {
					t.Errorf("cancel frame after %s, want 100s", s.now())
				}
				s.noFrame()
				s.ends(137, "cancel timeout")
				if s.killed != 100*time.Second+limit {
					t.Errorf("killed after %s, want 100s + %s", s.killed, limit)
				}
			})
		})
	}
}

func TestA5_Signals(t *testing.T) {
	t.Run("signal alone never kills", func(t *testing.T) {
		simulate(t, nil, func(s *sim) {
			s.frame(newJobRequest, "the job")
			s.signals <- syscall.SIGTERM
			s.frame(runnerShutdown, "")
			s.signals <- syscall.SIGTERM
			time.Sleep(time.Hour)
			s.exited <- 102
			s.noFrame()
			s.ends(102, "")
		})
	})
	t.Run("cancel, then signal", func(t *testing.T) {
		simulate(t, nil, func(s *sim) {
			s.frame(newJobRequest, "the job")
			s.cancel("5m0s")
			s.frame(cancelRequest, "")
			s.signals <- syscall.SIGTERM
			s.noFrame()
			s.ends(137, "cancel timeout")
			if s.killed != 286*time.Second {
				t.Errorf("killed after %s, want the cancel at 1s + 285s", s.killed)
			}
		})
	})
	t.Run("signal, then cancel", func(t *testing.T) {
		simulate(t, nil, func(s *sim) {
			s.frame(newJobRequest, "the job")
			s.signals <- syscall.SIGTERM
			s.frame(runnerShutdown, "")
			s.cancel("5m0s")
			s.noFrame()
			s.ends(137, "cancel timeout")
		})
	})
	t.Run("signal right after cancel", func(t *testing.T) {
		simulate(t, nil, func(s *sim) {
			s.frame(newJobRequest, "the job")
			s.cancel("5m0s")
			s.signals <- syscall.SIGTERM
			s.frame(cancelRequest, "")
			if s.now() != 0 {
				t.Errorf("cancel frame after %s, want it with the signal", s.now())
			}
			s.exited <- 103
			s.noFrame()
			s.ends(103, "")
		})
	})
}

func TestA6_JobGone(t *testing.T) {
	gone := func(_ context.Context, s *sim) error {
		if len(s.renewed) > 1 {
			return runservice.ErrNotFound
		}
		return nil
	}
	t.Run("alone", func(t *testing.T) {
		simulate(t, gone, func(s *sim) {
			s.frame(newJobRequest, "the job")
			s.frame(cancelRequest, "")
			s.noFrame()
			s.ends(137, "the job was over on GitHub")
			if s.killed != 90*time.Second || len(s.renewed) != 2 {
				t.Errorf("killed after %s, renewals at %v; want 90s and two", s.killed, s.renewed)
			}
		})
	})
	t.Run("after a cancel", func(t *testing.T) {
		simulate(t, gone, func(s *sim) {
			s.frame(newJobRequest, "the job")
			s.cancel("5m0s")
			s.frame(cancelRequest, "")
			s.noFrame()
			s.ends(137, "the job was over on GitHub")
			if s.killed != 90*time.Second {
				t.Errorf("killed after %s, want 90s", s.killed)
			}
		})
	})
	t.Run("does not extend a cancel", func(t *testing.T) {
		simulate(t, gone, func(s *sim) {
			s.frame(newJobRequest, "the job")
			s.cancel("10s")
			s.frame(cancelRequest, "")
			s.noFrame()
			s.ends(137, "cancel timeout")
			if s.killed != 46*time.Second {
				t.Errorf("killed after %s, want 46s", s.killed)
			}
		})
	})
}

func TestWorkerExitsWhileFrameWaits(t *testing.T) {
	simulate(t, nil, func(s *sim) {
		time.Sleep(time.Second)
		s.signals <- syscall.SIGTERM
		synctest.Wait()
		s.exited <- 134
		s.ends(134, "the Worker exited with code 134")
		if s.now() != time.Second {
			t.Errorf("ended after %s, want 1s", s.now())
		}
	})
}

func TestStartFails(t *testing.T) {
	a := &agent{log: slog.New(slog.DiscardHandler), cancelFile: filepath.Join(t.TempDir(), "cancel"),
		renew: func(context.Context) error { return nil },
		start: func() (*process, error) { return nil, &os.PathError{Path: "/secret", Err: syscall.ENOENT} }}
	r := a.run(t.Context())
	if want := (Report{1, neverRan, "", "could not start the Worker: no such file or directory"}); r != want {
		t.Errorf("report %+v, want %+v", r, want)
	}
}

func TestA7_ExitCode(t *testing.T) {
	for worker, want := range map[int]int{neverRan: 1, 0: 1, 1: 1, 99: 1, 100: 100, 103: 103, 105: 105, 106: 1, 134: 1} {
		if got := newReport(worker, "").exitCode(); got != want {
			t.Errorf("Worker exit %d gives %d, want %d", worker, got, want)
		}
	}
}

func TestA8_Reason(t *testing.T) {
	if got := oneLine("a\r\n\tb \xff c\n"); got != "a b ? c" {
		t.Errorf("got %q", got)
	}
	got := oneLine("x" + strings.Repeat("é", 400))
	if len(got) != 499 || !utf8.ValidString(got) {
		t.Errorf("%d bytes, valid: %v; want 499 without half a rune", len(got), utf8.ValidString(got))
	}
	for _, err := range []error{
		&os.PathError{Op: "open", Path: "/secret", Err: errors.New("no")},
		&net.OpError{Op: "dial", Err: &net.DNSError{Err: "no", Name: "secret"}},
	} {
		if got := cause(err); got != "no" {
			t.Errorf("cause %q", got)
		}
	}
}
