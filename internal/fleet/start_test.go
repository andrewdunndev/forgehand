package fleet

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"
	"gitlab.com/gitlab-org/fleeting/fleeting/plugin"
	"gitlab.com/gitlab-org/fleeting/fleeting/plugin/fleeting-plugin-dummy"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
)

const pidFileEnv = "FORGEHAND_TEST_PLUGIN_PID"

// TestMain makes the test binary its own fleeting plugin, so that Start runs a
// real process.
func TestMain(m *testing.M) {
	if os.Getenv(pidFileEnv) != "" {
		plugin.Main(&pidGroup{}, plugin.VersionInfo{})
		return
	}
	os.Exit(m.Run())
}

// pidGroup is a dummy plugin that leaves its process id in a file.
type pidGroup struct{ dummy.InstanceGroup }

func (g *pidGroup) Init(ctx context.Context, log hclog.Logger, s provider.Settings) (provider.ProviderInfo, error) {
	if err := os.WriteFile(os.Getenv(pidFileEnv), []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		return provider.ProviderInfo{}, err
	}
	return g.InstanceGroup.Init(ctx, log, s)
}

// usePlugin returns the plugin's path and a check that its process has ended.
func usePlugin(t *testing.T) (path string, wantGone func()) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path = filepath.Join(dir, "fleeting-plugin-test")
	if err := os.Symlink(self, path); err != nil {
		t.Fatal(err)
	}
	pidFile := filepath.Join(dir, "pid")
	t.Setenv(pidFileEnv, pidFile)
	return path, func() {
		t.Helper()
		b, err := os.ReadFile(pidFile)
		if err != nil {
			t.Fatalf("the plugin never started: %v", err)
		}
		pid, err := strconv.Atoi(string(b))
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, "the plugin process to end", func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) })
	}
}

func TestStartRunsThePluginAndShutdownEndsIt(t *testing.T) {
	path, wantGone := usePlugin(t)
	cfg := testConfig()
	cfg.Plugin = path
	cfg.PluginConfig = map[string]any{"MaxSize": 4}
	f, err := Start(cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f.Shutdown(ctx)
	wantGone()
}

func TestFailedStartEndsThePlugin(t *testing.T) {
	path, wantGone := usePlugin(t)
	cfg := testConfig()
	cfg.Plugin = path
	cfg.PluginConfig = map[string]any{"MaxSize": 1}
	if _, err := Start(cfg, Options{}); err == nil || !strings.Contains(err.Error(), "4 > 1") {
		t.Errorf("err = %v, want the plugin's limit of 1 to refuse max_instances 4", err)
	}
	wantGone()
}

func TestAFailedStartCanBeTriedAgainWithTheSameRegistry(t *testing.T) {
	path, wantGone := usePlugin(t)
	cfg := testConfig()
	cfg.Plugin = path
	reg := prometheus.NewRegistry()
	opts := Options{Name: "set", Metrics: reg}
	for range 2 {
		cfg.PluginConfig = map[string]any{"MaxSize": 1}
		if _, err := Start(cfg, opts); err == nil || !strings.Contains(err.Error(), "4 > 1") {
			t.Fatalf("err = %v, want the plugin's limit", err)
		}
	}
	cfg.PluginConfig = map[string]any{"MaxSize": 4}
	f, err := Start(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	metric(t, reg, "forgehand_prepare_consecutive_failures", map[string]string{"scaleset": "set"})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f.Shutdown(ctx)
	wantGone()
}

func TestStartNamesAPluginThatIsNotThere(t *testing.T) {
	cfg := testConfig()
	cfg.Plugin = filepath.Join(t.TempDir(), "fleeting-plugin-gone")
	if _, err := Start(cfg, Options{}); err == nil || !strings.Contains(err.Error(), "loading fleeting plugin") {
		t.Errorf("err = %v, want one about loading the plugin", err)
	}
}
