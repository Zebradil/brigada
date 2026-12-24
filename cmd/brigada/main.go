// Command brigada runs GitHub Actions jobs on Kubernetes, one pod per job.
package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"io"
	stdlog "log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
)

// version is set by the image build.
var version string

func main() {
	if info, ok := debug.ReadBuildInfo(); ok {
		version = cmp.Or(version, info.Main.Version)
	}
	path := flag.String("config", "", "configuration `file`")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("brigada", version)
		return
	}
	if *path == "" || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}

	log := setUpLogs(os.Stdout)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	context.AfterFunc(ctx, func() {
		stop() // so that a second signal ends the process at once
		log.Info("stopping")
	})
	log.Info("brigada", "version", version)
	if err := start(ctx, *path, log); err != nil {
		log.Error("brigada failed", "error", err)
		os.Exit(1)
	}
	log.Info("stopped")
}

// start collects everything that comes from outside and runs the controller with it.
func start(ctx context.Context, path string, log *slog.Logger) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	in := inputs{namespace: os.Getenv("POD_NAMESPACE"), pod: os.Getenv("POD_NAME"), log: log}
	if in.settings, err = parseConfig(data); err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	if in.credentials, err = readCredentials(in.settings.credentialsDir); err != nil {
		return fmt.Errorf("credentials: %w", err)
	}
	if in.namespace == "" || in.pod == "" {
		return fmt.Errorf("the environment variables POD_NAMESPACE and POD_NAME must be set")
	}
	cluster, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	// A job takes about ten requests until its pod exists. The defaults of 5 and 10 would delay a burst of jobs.
	cluster.QPS, cluster.Burst = 100, 200
	if in.client, err = kubernetes.NewForConfig(cluster); err != nil {
		return err
	}
	if in.listener, err = net.Listen("tcp", in.settings.listen); err != nil {
		return fmt.Errorf("configuration: listen: %w", err)
	}
	return run(ctx, in)
}

// setUpLogs makes everything in this process, including libraries, log JSON lines to w (C4).
func setUpLogs(w io.Writer) *slog.Logger {
	log := slog.New(slog.NewJSONHandler(w, nil))
	slog.SetDefault(log)
	stdlog.SetOutput(standardLog{log})
	klog.SetSlogLogger(log)
	return log
}

// standardLog receives the standard library's messages. It cuts them before the first quote, because net/http quotes
// the content of a reply that it did not expect.
type standardLog struct{ log *slog.Logger }

func (l standardLog) Write(p []byte) (int, error) {
	text, _, _ := strings.Cut(string(p), `"`)
	l.log.Warn(strings.TrimSpace(text), "source", "standard library")
	return len(p), nil
}
