package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/actions/scaleset"
	"github.com/hashicorp/go-hclog"

	"gitlab.com/dunn.dev/forgehand/internal/config"
	"gitlab.com/dunn.dev/forgehand/internal/github"
	"gitlab.com/dunn.dev/forgehand/internal/githubtest"
)

func TestExecuteUsage(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "forgehand.toml")
	if err := os.WriteFile(cfg, []byte("log_level = \"info\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"no command", nil, 2, "usage"},
		{"unknown command", []string{"serve"}, 2, "unknown command"},
		{"no config flag", []string{"run"}, 2, "-c is required"},
		{"missing file", []string{"check", "-c", filepath.Join(t.TempDir(), "none.toml")}, 1, "no such file"},
		{"invalid config", []string{"check", "-c", cfg}, 1, "scalesets"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := execute(tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("code = %d, stderr = %q; want %d containing %q", code, stderr.String(), tc.code, tc.want)
			}
		})
	}
}

// A service manager and a deploy script see only the exit code.
func TestExecuteExitsNonZeroWhenRunOrCheckFails(t *testing.T) {
	t.Setenv("STATE_DIRECTORY", "")
	write := func(level string) string {
		path := filepath.Join(t.TempDir(), "forgehand.toml")
		if err := os.WriteFile(path, fmt.Appendf(nil, `
log_level = %q
[[scalesets]]
name = "example"
url = "https://github.com/owner/repo"
labels = ["self-hosted"]
[scalesets.github_app]
client_id = "Iv1.example"
installation_id = 1
private_key_path = "/nonexistent/app.pem"
[scalesets.runner]
dir = "/opt/actions-runner"
[scalesets.autoscaler]
plugin = "/nonexistent/fleeting-plugin-example"
max_instances = 1
[scalesets.autoscaler.connector_config]
username = "runner"
key_path = "/nonexistent/id"
use_static_credentials = true
`, level), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, tc := range []struct {
		name, command, level, want string
	}{
		{"run", "run", "info", "STATE_DIRECTORY is not set"},
		{"check", "check", "info", "private_key_path"},
		{"log level", "check", "loud", `log_level "loud"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := execute([]string{tc.command, "-c", write(tc.level)}, &stdout, &stderr)
			if code != 1 || !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("code = %d, stderr = %q; want 1 and %q", code, stderr.String(), tc.want)
			}
		})
	}
}

func TestExecuteHelpAndVersion(t *testing.T) {
	for _, args := range [][]string{{"help"}, {"-h"}, {"--help"}, {"run", "-h"}, {"check", "--help"}} {
		var stdout, stderr bytes.Buffer
		code := execute(args, &stdout, &stderr)
		out := stdout.String()
		if code != 0 || stderr.Len() != 0 || !strings.Contains(out, "forgehand run -c") || !strings.Contains(out, "forgehand check -c") || !strings.Contains(out, "-c is the path") {
			t.Errorf("%v: code = %d, stdout = %q, stderr = %q", args, code, out, stderr.String())
		}
	}

	old := Version
	Version = "v1.2.3"
	t.Cleanup(func() { Version = old })
	for _, args := range [][]string{{"version"}, {"--version"}} {
		var stdout, stderr bytes.Buffer
		if code := execute(args, &stdout, &stderr); code != 0 || stdout.String() != "forgehand v1.2.3\n" {
			t.Errorf("%v: code = %d, stdout = %q", args, code, stdout.String())
		}
	}
}

func checkDaemon(t *testing.T, api github.API, err error, edit ...func(*config.ScaleSet)) *daemon {
	t.Helper()
	dir := t.TempDir()
	appKey := filepath.Join(dir, "app.pem")
	sshKey := filepath.Join(dir, "id")
	for _, f := range []string{appKey, sshKey} {
		if err := os.WriteFile(f, []byte("key"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := testConfig(5)
	cfg.ScaleSets[0].GitHubApp.PrivateKeyPath = appKey
	cfg.ScaleSets[0].Autoscaler.Plugin = "fleeting-plugin-example"
	cfg.ScaleSets[0].Autoscaler.ConnectorConfig.KeyPath = sshKey
	for _, e := range edit {
		e(&cfg.ScaleSets[0])
	}
	return newDaemon(cfg, deps{
		hostname:   "testhost",
		newAPI:     func(config.ScaleSet) (github.API, error) { return api, err },
		lookPlugin: func(p string) (string, error) { return "/plugins/" + p, nil },
	}, hclog.NewNullLogger())
}

func TestCheck(t *testing.T) {
	ctx := context.Background()

	t.Run("new set", func(t *testing.T) {
		api := githubtest.NewFake()
		var out bytes.Buffer
		if err := checkDaemon(t, api, nil).check(ctx, &out); err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if last := lines[len(lines)-1]; !strings.HasPrefix(last, "ok:") || !strings.Contains(last, "checked when run starts the plugin") {
			t.Errorf("last line = %q, want an ok line saying plugin_config is checked at run", last)
		}
		if !strings.Contains(out.String(), "plugin resolves to /plugins/fleeting-plugin-example") {
			t.Errorf("out = %q, want the resolved plugin path", out.String())
		}
		if !strings.Contains(out.String(), "will be created") || len(api.CreatedSets()) != 0 {
			t.Errorf("out = %q, created = %d: check must not create", out.String(), len(api.CreatedSets()))
		}
	})

	t.Run("existing set", func(t *testing.T) {
		api := githubtest.NewFake()
		api.Sets["example"] = &scaleset.RunnerScaleSet{ID: 9, Labels: []scaleset.Label{{Name: "self-hosted"}, {Name: "example"}}, RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true}}
		var out bytes.Buffer
		if err := checkDaemon(t, api, nil).check(ctx, &out); err != nil || !strings.Contains(out.String(), "scale set 9 exists") {
			t.Errorf("err = %v, out = %q", err, out.String())
		}
	})

	t.Run("keyless connector_config", func(t *testing.T) {
		noKey := func(s *config.ScaleSet) { s.Autoscaler.ConnectorConfig.KeyPath = "" }
		if err := checkDaemon(t, githubtest.NewFake(), nil, noKey).check(ctx, &bytes.Buffer{}); err != nil {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("label drift", func(t *testing.T) {
		api := githubtest.NewFake()
		api.Sets["example"] = &scaleset.RunnerScaleSet{ID: 9, Labels: []scaleset.Label{{Name: "example"}}}
		if err := checkDaemon(t, api, nil).check(ctx, &bytes.Buffer{}); !errors.Is(err, github.ErrLabelDrift) {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("self-update allowed", func(t *testing.T) {
		api := githubtest.NewFake()
		api.Sets["example"] = &scaleset.RunnerScaleSet{ID: 9, Labels: []scaleset.Label{{Name: "self-hosted"}, {Name: "example"}}}
		err := checkDaemon(t, api, nil).check(ctx, &bytes.Buffer{})
		if !errors.Is(err, github.ErrUpdateEnabled) || !strings.Contains(err.Error(), "rename the scale set") || strings.Contains(err.Error(), "client_id") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("auth failure names the next action", func(t *testing.T) {
		api := githubtest.NewFake()
		api.GetScaleSetErr = errors.New("404 installation not found")
		err := checkDaemon(t, api, nil).check(ctx, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "App is installed on https://github.com/example/Example") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("unreadable key", func(t *testing.T) {
		err := checkDaemon(t, nil, errors.New("read github_app.private_key_path: no such file")).check(ctx, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "private_key_path") {
			t.Errorf("err = %v", err)
		}
	})
	for _, tc := range []struct {
		name string
		edit func(*config.ScaleSet)
		want string
	}{
		{"missing app key", func(s *config.ScaleSet) { s.GitHubApp.PrivateKeyPath += ".gone" }, "github_app.private_key_path: "},
		{"missing connector key", func(s *config.ScaleSet) { s.Autoscaler.ConnectorConfig.KeyPath += ".gone" }, "connector_config.key_path: "},
		{"key is a directory", func(s *config.ScaleSet) {
			s.Autoscaler.ConnectorConfig.KeyPath = filepath.Dir(s.Autoscaler.ConnectorConfig.KeyPath)
		}, "is a directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			err := checkDaemon(t, githubtest.NewFake(), nil, tc.edit).check(ctx, &out)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want one containing %q", err, tc.want)
			}
			if strings.Contains(out.String(), "ok:") {
				t.Errorf("out = %q: a failed check must not say ok", out.String())
			}
		})
	}

	t.Run("plugin not found names the next action", func(t *testing.T) {
		d := checkDaemon(t, githubtest.NewFake(), nil)
		d.deps.lookPlugin = func(string) (string, error) { return "", errors.New("not found") }
		var out bytes.Buffer
		err := d.check(ctx, &out)
		if err == nil || !strings.Contains(err.Error(), "autoscaler.plugin") || !strings.Contains(err.Error(), "install the plugin") || strings.Contains(out.String(), "ok:") {
			t.Errorf("err = %v, out = %q", err, out.String())
		}
	})
}

func TestReapWarning(t *testing.T) {
	minutes := func(n int) config.Duration { return config.Duration(time.Duration(n) * time.Minute) }
	for _, tc := range []struct {
		name         string
		listen, idle int
		plugin       map[string]any
		want         []string
	}{
		{"shorter than the guard", 20, 6, map[string]any{"reap_after": "15m"}, []string{"reap_after is 15m", "listen_timeout 20m0s", "idle_timeout 6m0s", "31m0s", "raise reap_after"}},
		{"as long as the guard", 20, 6, map[string]any{"reap_after": "31m"}, []string{"reap_after is 31m"}},
		{"raised as advised", 20, 6, map[string]any{"reap_after": "6h31m"}, nil},
		{"longer than the guard", 20, 6, map[string]any{"reap_after": "31m1s"}, nil},
		{"no reap_after", 20, 6, map[string]any{"name_prefix": "ci-"}, nil},
		{"empty reap_after", 20, 6, map[string]any{"reap_after": ""}, nil},
		{"not a duration", 20, 6, map[string]any{"reap_after": 15}, nil},
		{"no plugin_config", 20, 6, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			edit := func(s *config.ScaleSet) {
				s.Runner.ListenTimeout, s.Runner.IdleTimeout = minutes(tc.listen), minutes(tc.idle)
				s.Autoscaler.PluginConfig = tc.plugin
			}
			verify := func(where, out string) {
				t.Helper()
				var warned []string
				for line := range strings.Lines(out) {
					if strings.Contains(line, "reap_after") {
						warned = append(warned, line)
					}
				}
				if tc.want == nil {
					if len(warned) != 0 {
						t.Errorf("%s warned %q, want nothing", where, warned)
					}
					return
				}
				if len(warned) != 2 || !strings.Contains(warned[0], "example") || !strings.Contains(warned[1], "second") {
					t.Fatalf("%s warned %q, want one line for each scale set", where, warned)
				}
				for _, want := range tc.want {
					if !strings.Contains(warned[0], want) {
						t.Errorf("%s warned %q, want it to say %q", where, warned[0], want)
					}
				}
			}

			d := checkDaemon(t, githubtest.NewFake(), nil, edit)
			second := d.cfg.ScaleSets[0]
			second.Name = "second"
			d.cfg.ScaleSets = append(d.cfg.ScaleSets, second)
			var out bytes.Buffer
			if err := d.check(context.Background(), &out); err != nil {
				t.Fatalf("check failed: %v", err)
			}
			if !strings.Contains(out.String(), "ok:") {
				t.Errorf("out = %q, want ok: a warning is not an error", out.String())
			}
			verify("check", out.String())

			r := newRig(t, d.cfg)
			r.start()
			r.wait("both scale sets started", func() bool { n, _ := r.fleetOptions(); return n == 2 })
			r.sigs <- syscall.SIGTERM
			if err, ok := r.result(5 * time.Second); !ok || err != nil {
				t.Fatalf("run = %v (returned %v)", err, ok)
			}
			verify("run", r.out.String())
		})
	}
}

func TestResolveVersion(t *testing.T) {
	read := func(v string) func() (*debug.BuildInfo, bool) {
		return func() (*debug.BuildInfo, bool) { return &debug.BuildInfo{Main: debug.Module{Version: v}}, true }
	}
	for _, tt := range []struct {
		name, stamped string
		read          func() (*debug.BuildInfo, bool)
		want          string
	}{
		{"stamped wins", "v9", read("v0.1.0"), "v9"},
		{"module version", "dev", read("v0.1.0"), "v0.1.0"},
		{"devel build", "dev", read("(devel)"), "dev"},
		{"no build info", "dev", func() (*debug.BuildInfo, bool) { return nil, false }, "dev"},
	} {
		if got := resolveVersion(tt.stamped, tt.read); got != tt.want {
			t.Errorf("%s: got %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestVersionCommandUsesModuleVersion(t *testing.T) {
	old := readBuildInfo
	t.Cleanup(func() { readBuildInfo = old })
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{Main: debug.Module{Version: "v0.1.0"}}, true
	}
	var out, errb bytes.Buffer
	if code := execute([]string{"version"}, &out, &errb); code != 0 || strings.TrimSpace(out.String()) != "forgehand v0.1.0" {
		t.Errorf("code %d, out %q", code, out.String())
	}
}

func TestRunHandlesQuitHandoffAndStopSignals(t *testing.T) {
	for _, want := range []os.Signal{syscall.SIGQUIT, syscall.SIGUSR1, syscall.SIGTERM, syscall.SIGINT} {
		if !slices.Contains(runSignals, want) {
			t.Errorf("runSignals lacks %v", want)
		}
	}
}
