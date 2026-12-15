// Command downbeat-agent watches a Kubernetes cluster's CronJobs and
// reports their runs to Downbeat (https://downbeat.sh). Install it with the
// Helm chart in charts/downbeat-agent; settings come from the environment
// (see internal/agent/config.go).
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/downbeat-hq/agent/internal/agent"
)

// version is set at build time: -ldflags "-X main.version=v0.1.0".
var version = "dev"

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "version" || os.Args[1] == "-version" || os.Args[1] == "--version") {
		fmt.Println(version)
		return
	}
	level := slog.LevelInfo
	if os.Getenv("DOWNBEAT_DEBUG") != "" {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	if err := run(log); err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := agent.ConfigFromEnv(nil)
	if err != nil {
		return err
	}
	cfg.Version = version
	rc, err := kubeConfig()
	if err != nil {
		return err
	}
	rc.UserAgent = "downbeat-agent/" + version
	kube, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Info("starting", "version", version)
	return agent.New(cfg, kube, log).Run(ctx)
}

// kubeConfig uses the pod's service account inside a cluster, and
// KUBECONFIG (or ~/.kube/config) outside one, for development.
func kubeConfig() (*rest.Config, error) {
	if rc, err := rest.InClusterConfig(); err == nil {
		return rc, nil
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, nil).ClientConfig()
}
