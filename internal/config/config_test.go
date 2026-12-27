package config

import (
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

const valid = `
log_level = "info"
listen_address = "127.0.0.1:9253"
shutdown_timeout = 30

[[scalesets]]
name = "example"
url = "https://github.com/owner/repo"
labels = ["self-hosted", "example"]
  [scalesets.github_app]
  client_id = "Iv1.example"
  installation_id = 12345678
  private_key_path = "/var/srv/forgehand/.config/forgehand/app.pem"
  [scalesets.runner]
  dir = "/opt/actions-runner"
  listen_timeout = "3m"
  idle_timeout = "5m"
  [scalesets.autoscaler]
  plugin = "fleeting-plugin-static"
  max_instances = 2
  instance_ready_command = "true"
  instance_acquire_timeout = "15m"
  failure_threshold = 3
    [scalesets.autoscaler.plugin_config]
    address = "10.0.0.1"
    pool = ["a", "b"]
    [scalesets.autoscaler.connector_config]
    username = "runner"
    key_path = "/var/srv/forgehand/.config/forgehand/guest-ssh"
    timeout = "10m"
  [[scalesets.autoscaler.policy]]
  idle_count = 0
`

func TestParseValid(t *testing.T) {
	cfg, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.ScaleSets[0]
	if cfg.ShutdownDuration() != 30*time.Second {
		t.Errorf("shutdown = %v", cfg.ShutdownDuration())
	}
	if s.Runner.ListenTimeout != Duration(3*time.Minute) || s.Autoscaler.ConnectorConfig.Timeout != Duration(10*time.Minute) {
		t.Errorf("durations not parsed: %+v %+v", s.Runner, s.Autoscaler.ConnectorConfig)
	}
	if s.Autoscaler.MaxInstances != 2 || len(s.Autoscaler.Policy) != 1 {
		t.Errorf("autoscaler = %+v", s.Autoscaler)
	}
}

func TestParseDefaults(t *testing.T) {
	min := strings.NewReplacer(
		"log_level = \"info\"\n", "",
		"shutdown_timeout = 30\n", "",
		"  listen_timeout = \"3m\"\n", "",
		"  idle_timeout = \"5m\"\n", "",
		"  instance_acquire_timeout = \"15m\"\n", "",
	).Replace(valid)
	cfg, err := Parse([]byte(min))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.ScaleSets[0]
	if cfg.ShutdownTimeout != 30 || cfg.LogLevel != "info" ||
		s.Runner.ListenTimeout != Duration(3*time.Minute) || s.Runner.IdleTimeout != Duration(5*time.Minute) ||
		s.Autoscaler.InstanceAcquireTimeout != Duration(15*time.Minute) {
		t.Errorf("defaults not applied: %+v", cfg)
	}
}

func TestBareIntegerDurationIsRejected(t *testing.T) {
	for _, key := range []string{"listen_timeout", "idle_timeout", "instance_acquire_timeout", "timeout"} {
		old := key + " = \""
		i := strings.Index(valid, old)
		if i < 0 {
			t.Fatalf("%s not in the fixture", key)
		}
		j := i + len(old) + strings.Index(valid[i+len(old):], "\"") + 1
		bad := valid[:i] + key + " = 180" + valid[j:]
		_, err := Parse([]byte(bad))
		if err == nil || !strings.Contains(err.Error(), `use a string such as "3m"`) {
			t.Errorf("%s = 180: err = %v", key, err)
		}
	}
}

func TestNamePrefixUniqueness(t *testing.T) {
	two := func(first, second string) string {
		a := strings.Replace(valid, `address = "10.0.0.1"`, `address = "10.0.0.1"`+"\n    name_prefix = \""+first+"\"", 1)
		b := strings.Replace(valid, `name = "example"`, `name = "other"`, 1)
		b = strings.Replace(b, `address = "10.0.0.1"`, `address = "10.0.0.1"`+"\n    name_prefix = \""+second+"\"", 1)
		return a + b[strings.Index(b, "[[scalesets]]"):]
	}
	tests := []struct {
		name, first, second, want string
	}{
		{"duplicate rejected", "forgehand-", "forgehand-", `name_prefix "forgehand-" is already used by scale set`},
		{"nested accepted", "forgehand-", "forgehand-tpm-", ""},
		{"distinct accepted", "alpha-", "beta-", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(two(tt.first, tt.second)))
			if tt.want == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %v does not contain %q", err, tt.want)
			}
			if !strings.Contains(err.Error(), `"example"`) || !strings.Contains(err.Error(), `"other"`) {
				t.Errorf("error %q should name both scale sets", err)
			}
		})
	}
}

func TestParseRejects(t *testing.T) {
	tests := []struct {
		name string
		edit func(string) string
		want string
	}{
		{"capacity_per_instance", func(s string) string {
			return strings.Replace(s, "max_instances = 2", "max_instances = 2\n  capacity_per_instance = 2", 1)
		}, "scalesets[0].autoscaler.capacity_per_instance: forgehand runs one JIT runner per VM; remove this key"},
		{"max_use_count", func(s string) string {
			return strings.Replace(s, "max_instances = 2", "max_instances = 2\n  max_use_count = 1", 1)
		}, "scalesets[0].autoscaler.max_use_count: forgehand runs one JIT runner per VM; remove this key"},
		{"password", func(s string) string {
			return strings.Replace(s, "username = \"runner\"", "username = \"runner\"\n    password = \"pw\"", 1)
		}, "scalesets[0].autoscaler.connector_config.password: secrets reach forgehand only as key files"},
		{"runner_group", func(s string) string {
			return strings.Replace(s, "labels = ", "runner_group = \"Default\"\nlabels = ", 1)
		}, "runner_group: unknown key"},
		{"delete_instances_on_shutdown", func(s string) string {
			return strings.Replace(s, "max_instances = 2", "max_instances = 2\n  delete_instances_on_shutdown = true", 1)
		}, "scalesets[0].autoscaler.delete_instances_on_shutdown: forgehand always deletes the VMs when it stops; remove this key"},
		{"idle_runner_timeout", func(s string) string {
			return strings.Replace(s, "idle_timeout", "idle_runner_timeout", 1)
		}, "idle_runner_timeout: unknown key"},
		{"unknown key", func(s string) string {
			return strings.Replace(s, "max_instances = 2", "max_instances = 2\n  state_storage = true", 1)
		}, "state_storage: unknown key"},
		{"negative listen_timeout", func(s string) string {
			return strings.Replace(s, `listen_timeout = "3m"`, `listen_timeout = "-3m"`, 1)
		}, "runner timeouts must be positive"},
		{"shutdown_timeout string", func(s string) string {
			return strings.Replace(s, "shutdown_timeout = 30", `shutdown_timeout = "30s"`, 1)
		}, "shutdown_timeout: use integer seconds, for example 30; got 30s"},
		{"shutdown_timeout zero", func(s string) string { return strings.Replace(s, "shutdown_timeout = 30", "shutdown_timeout = 0", 1) }, "shutdown_timeout: must be positive"},
		{"no scalesets", func(string) string { return `log_level = "info"` }, "at least one [[scalesets]]"},
		{"no name", func(s string) string { return strings.Replace(s, `name = "example"`, "", 1) }, "name is required"},
		{"static without username", func(s string) string {
			return strings.Replace(s, `username = "runner"`, "use_static_credentials = true", 1)
		}, "use_static_credentials needs connector_config.username"},
		{"no labels", func(s string) string { return strings.Replace(s, `labels = ["self-hosted", "example"]`, "", 1) }, "labels is required"},
		{"empty label", func(s string) string { return strings.Replace(s, `"example"]`, `""]`, 1) }, "empty label"},
		{"no client_id", func(s string) string { return strings.Replace(s, `client_id = "Iv1.example"`, "", 1) }, "github_app.client_id"},
		{"no installation_id", func(s string) string { return strings.Replace(s, "installation_id = 12345678", "", 1) }, "github_app.installation_id"},
		{"no private_key_path", func(s string) string {
			return strings.Replace(s, `private_key_path = "/var/srv/forgehand/.config/forgehand/app.pem"`, "", 1)
		}, "github_app.private_key_path"},
		{"no runner dir", func(s string) string { return strings.Replace(s, `dir = "/opt/actions-runner"`, "", 1) }, "runner.dir"},
		{"no plugin", func(s string) string { return strings.Replace(s, `plugin = "fleeting-plugin-static"`, "", 1) }, "autoscaler.plugin is required"},
		{"no max_instances", func(s string) string { return strings.Replace(s, "max_instances = 2", "", 1) }, "max_instances"},
		{"static without key_path", func(s string) string {
			return strings.Replace(s, `key_path = "/var/srv/forgehand/.config/forgehand/guest-ssh"`, "use_static_credentials = true", 1)
		}, "use_static_credentials needs connector_config.key_path"},
		{"name dot", func(s string) string { return strings.Replace(s, `name = "example"`, `name = "."`, 1) }, "one path segment"},
		{"name dotdot", func(s string) string { return strings.Replace(s, `name = "example"`, `name = ".."`, 1) }, "one path segment"},
		{"name slash", func(s string) string { return strings.Replace(s, `name = "example"`, `name = "a/b"`, 1) }, "one path segment"},
		{"name traversal", func(s string) string { return strings.Replace(s, `name = "example"`, `name = "../x"`, 1) }, "one path segment"},
		{"name backslash", func(s string) string { return strings.Replace(s, `name = "example"`, `name = "a\\b"`, 1) }, "one path segment"},
		{"name newline", func(s string) string { return strings.Replace(s, `name = "example"`, `name = "a\nb"`, 1) }, "one path segment"},
		{"name empty", func(s string) string { return strings.Replace(s, `name = "example"`, `name = ""`, 1) }, "name is required"},
		{"policy period", func(s string) string {
			return strings.Replace(s, "idle_count = 0", "idle_count = 0\n  periods = [\"every day\"]", 1)
		}, `scalesets[0] "example": autoscaler.policy[0]: `},
		{"policy timezone", func(s string) string {
			return s + "  [[scalesets.autoscaler.policy]]\n  timezone = \"Nowhere/Land\"\n"
		}, `scalesets[0] "example": autoscaler.policy[1]: `},
		{"duplicate name", func(s string) string { return s + valid[strings.Index(valid, "[[scalesets]]"):] }, "duplicate scale set name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.edit(valid)))
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestParseRefusesWhatIsNotATable(t *testing.T) {
	const top = "log_level = \"info\"\n"
	tests := map[string]string{
		`scalesets[0].runner: must be a table`:                      "[[scalesets]]\nrunner = 5\n",
		`scalesets[0].autoscaler.connector_config: must be a table`: "[[scalesets]]\n[[scalesets.autoscaler.connector_config]]\nusername = \"ci\"\n",
		`scalesets[0].autoscaler.scale_throttle: must be a table`:   "[[scalesets]]\n[scalesets.autoscaler]\nscale_throttle = []\n",
		`scalesets[0].autoscaler.policy[0]: must be a table`:        "[[scalesets]]\n[scalesets.autoscaler]\npolicy = [5]\n",
	}
	for want, config := range tests {
		if _, err := Parse([]byte(top + config)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) = %v; want %q", config, err, want)
		}
	}
	empty := top + "[[scalesets]]\n[scalesets.autoscaler.scale_throttle]\n"
	if _, err := Parse([]byte(empty)); err != nil && strings.Contains(err.Error(), "must be a table") {
		t.Errorf("an empty table is refused: %v", err)
	}
}

func TestParseReportsEveryError(t *testing.T) {
	second := strings.Replace(valid[strings.Index(valid, "[[scalesets]]"):], `"example"`, `"second"`, 1)
	tests := []struct {
		name  string
		edits []string // pairs: old, new
		want  []string
	}{
		{"unknown key, duration, log level and url", []string{
			`log_level = "info"`, `log_level = "loud"`,
			`listen_address = `, "metrics = true\nlisten_address = ",
			`listen_timeout = "3m"`, `listen_timeout = 180`,
			`https://github.com/owner/repo`, `https://example.com/owner/repo`,
		}, []string{
			`metrics: unknown key; remove it`,
			`scalesets[0].runner.listen_timeout: got 180; use a string such as "3m"`,
			`log_level "loud" is not one of trace, debug, info, warn, error`,
			`scalesets[0] "example": url must be https://github.com/<owner>/<repo>`,
		}},
		{"wrong types in every kind of table", []string{
			`shutdown_timeout = 30`, `shutdown_timeout = "30s"`,
			`failure_threshold = 3`, `failure_threshold = "three"`,
			`timeout = "10m"`, "timeout = \"soon\"\n    password = \"pw\"",
			`idle_count = 0`, "idle_count = true\n  periods = [\"every day\"]",
		}, []string{
			`scalesets[0].autoscaler.connector_config.password: secrets reach forgehand only as key files; remove this key and use key_path`,
			`scalesets[0].autoscaler.connector_config.timeout: invalid duration "soon"; use a string such as "3m"`,
			`scalesets[0].autoscaler.failure_threshold: incompatible types: TOML value has type string; destination has type integer`,
			`scalesets[0].autoscaler.policy[0].idle_count: incompatible types: TOML value has type bool; destination has type integer`,
			`shutdown_timeout: use integer seconds, for example 30; got 30s`,
			`scalesets[0] "example": autoscaler.policy[0]: `,
		}},
		{"two scale sets", []string{
			`idle_timeout = "5m"`, `idle_timeout = 300`,
			`idle_count = 0` + "\n", "idle_count = 0\n" + strings.Replace(second, `plugin = "fleeting-plugin-static"`, `plugins = "x"`, 1),
		}, []string{
			`scalesets[0].runner.idle_timeout: got 300; use a string such as "3m"`,
			`scalesets[1].autoscaler.plugins: unknown key; remove it`,
			`scalesets[1] "second": autoscaler.plugin is required`,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := valid
			for i := 0; i < len(tt.edits); i += 2 {
				if !strings.Contains(config, tt.edits[i]) {
					t.Fatalf("%q is not in the fixture", tt.edits[i])
				}
				config = strings.Replace(config, tt.edits[i], tt.edits[i+1], 1)
			}
			_, err := Parse([]byte(config))
			if err == nil {
				t.Fatal("expected an error")
			}
			lines := strings.Split(err.Error(), "\n")
			if len(lines) != len(tt.want) {
				t.Fatalf("got %d errors, want %d:\n%v", len(lines), len(tt.want), err)
			}
			for i, want := range tt.want {
				if !strings.HasPrefix(lines[i], want) {
					t.Errorf("error %d = %q, want %q", i, lines[i], want)
				}
			}
		})
	}
}

func TestPluginConfigIsOpaque(t *testing.T) {
	cfg, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	pc := cfg.ScaleSets[0].Autoscaler.PluginConfig
	if pc["address"] != "10.0.0.1" || len(pc) != 2 {
		t.Errorf("plugin_config = %v", pc)
	}

	for name, table := range map[string]string{
		"header": "    [scalesets.autoscaler.plugin_config.instances.vm1]\n    address = \"10.0.0.2\"\n",
		"inline": "    instances = { vm1 = { address = \"10.0.0.2\" } }\n",
	} {
		nested := strings.Replace(valid, "    pool = [\"a\", \"b\"]\n", "    pool = [\"a\", \"b\"]\n"+table, 1)
		cfg, err := Parse([]byte(nested))
		if err != nil {
			t.Errorf("%s: nested plugin_config table rejected: %v", name, err)
			continue
		}
		inst, _ := cfg.ScaleSets[0].Autoscaler.PluginConfig["instances"].(map[string]any)
		vm, _ := inst["vm1"].(map[string]any)
		if vm["address"] != "10.0.0.2" {
			t.Errorf("%s: instances = %v", name, cfg.ScaleSets[0].Autoscaler.PluginConfig["instances"])
		}
	}
	if _, err := Parse([]byte(strings.Replace(valid, "  [scalesets.runner]\n", "  [scalesets.runner]\n  extra = { a = 1 }\n", 1))); err == nil {
		t.Error("a nested unknown key outside plugin_config was accepted")
	}

	bare := strings.Replace(valid, "    [scalesets.autoscaler.plugin_config]\n    address = \"10.0.0.1\"\n    pool = [\"a\", \"b\"]\n", "", 1)
	if bare == valid {
		t.Fatal("edit did not apply")
	}
	if _, err := Parse([]byte(bare)); err != nil {
		t.Errorf("a config without plugin_config keys is rejected: %v", err)
	}
}

func TestExampleConfigLoads(t *testing.T) {
	cfg, err := Load("../../examples/forgehand.toml")
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.ScaleSets[0]
	if len(cfg.ScaleSets) != 1 || s.Autoscaler.ConnectorConfig.Protocol != "ssh" || len(s.Autoscaler.Policy) != 1 || cfg.ListenAddress != "127.0.0.1:9253" {
		t.Errorf("example config = %+v", cfg)
	}
}

// TestExampleHardwareLoads takes one comment level off the hardware classes at
// the end of the example, as its reader would.
func TestExampleHardwareLoads(t *testing.T) {
	data, err := os.ReadFile("../../examples/forgehand.toml")
	if err != nil {
		t.Fatal(err)
	}
	example, hardware, ok := strings.Cut(string(data), "from each line of its block.\n")
	if !ok {
		t.Fatal("the example no longer introduces its hardware classes")
	}
	hardware = regexp.MustCompile(`(?m)^# ?`).ReplaceAllString(hardware, "")
	cfg, err := Parse([]byte(example + "\n" + hardware))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.ScaleSets) != 3 {
		t.Fatalf("got %d scale sets, want 3", len(cfg.ScaleSets))
	}
	for _, s := range cfg.ScaleSets {
		filter, _ := s.Autoscaler.PluginConfig["nwfilter_parameters"].(map[string]any)
		if s.Autoscaler.PluginConfig["nwfilter"] != "clean-traffic" || filter["CTRL_IP_LEARNING"] != "dhcp" || filter["DHCPSERVER"] == nil {
			t.Errorf("%s: guests could take each other's address: %v", s.Name, s.Autoscaler.PluginConfig)
		}
	}
}

// TestDocumentedKeys holds the key tables in docs/configuration.md to the keys
// in Config and to the defaults that Parse sets.
func TestDocumentedKeys(t *testing.T) {
	doc, err := os.ReadFile("../../docs/configuration.md")
	if err != nil {
		t.Fatal(err)
	}
	documented := map[string]string{}
	for _, row := range regexp.MustCompile("(?m)^\\| `([a-z_.]+)` \\| `?([^|`]+)`? \\|").FindAllStringSubmatch(string(doc), -1) {
		documented[row[1]] = row[2]
	}
	keys := tomlKeys(reflect.TypeFor[Config](), "")
	for _, key := range keys {
		if documented[key] == "" {
			t.Errorf("docs/configuration.md does not list %s", key)
		}
	}
	for key := range documented {
		if !slices.Contains(keys, key) {
			t.Errorf("docs/configuration.md lists %s, which is no key", key)
		}
	}
	for key, d := range map[string]Duration{
		"runner.listen_timeout":               defaultListenTimeout,
		"runner.idle_timeout":                 defaultIdleTimeout,
		"autoscaler.instance_acquire_timeout": defaultInstanceAcquireTimeout,
		"shutdown_timeout":                    Duration(defaultShutdownTimeout * time.Second),
	} {
		got := documented[key]
		if key == "shutdown_timeout" {
			got += "s"
		}
		if parsed, err := time.ParseDuration(got); err != nil || Duration(parsed) != d {
			t.Errorf("docs/configuration.md gives %s the default %s, the code %s", key, got, time.Duration(d))
		}
	}
}

// tomlKeys lists the keys of a table and of the tables in it, a scale set's
// without their prefix.
func tomlKeys(table reflect.Type, prefix string) []string {
	var keys []string
	for f := range table.Fields() {
		key, typ := prefix+f.Tag.Get("toml"), f.Type
		if typ.Kind() == reflect.Slice {
			typ = typ.Elem()
		}
		switch {
		case key == "scalesets":
			keys = append(keys, tomlKeys(typ, "")...)
		case typ.Kind() == reflect.Struct:
			keys = append(keys, tomlKeys(typ, key+".")...)
		default:
			keys = append(keys, key)
		}
	}
	return keys
}

func TestParseRejectsURLForms(t *testing.T) {
	const want = "url must be https://github.com/<owner>/<repo>, for example https://github.com/owner/repo"
	for _, u := range []string{
		"owner/repo",
		"",
		"http://github.com/owner/repo",
		"https://gitlab.com/owner/repo",
		"https://github.com",
		"https://github.com/",
		"https://github.com/owner",
		"https://github.com/owner/",
		"https://github.com/owner/repo/",
		"https://github.com/owner/repo.git",
		"https://github.com/owner/repo/issues",
		"https://github.com//repo",
		"https://user@github.com/owner/repo",
		"https://user:pass@github.com/owner/repo",
		"https://github.com/owner/repo?tab=readme",
		"https://github.com/owner/repo?",
		"https://github.com/owner/repo#readme",
		"https://github.com:8443/owner/repo",
	} {
		t.Run(u, func(t *testing.T) {
			_, err := Parse([]byte(strings.Replace(valid, "https://github.com/owner/repo", u, 1)))
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("err = %v, want it to contain %q", err, want)
			}
		})
	}
}

func TestParseAcceptsStaticCredentials(t *testing.T) {
	cfg, err := Parse([]byte(strings.Replace(valid, `username = "runner"`, "use_static_credentials = true\n    username = \"runner\"", 1)))
	if err != nil {
		t.Fatal(err)
	}
	c := cfg.ScaleSets[0].Autoscaler.ConnectorConfig
	if !c.UseStaticCredentials || c.KeyPath != "/var/srv/forgehand/.config/forgehand/guest-ssh" || c.Username != "runner" {
		t.Errorf("connector_config = %+v", c)
	}
}

func TestParseAcceptsNamesWithDots(t *testing.T) {
	for _, name := range []string{"ci.linux", "a..b", ".hidden", "trailing."} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Parse([]byte(strings.Replace(valid, `name = "example"`, fmt.Sprintf("name = %q", name), 1)))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ScaleSets[0].Name != name {
				t.Errorf("name = %q", cfg.ScaleSets[0].Name)
			}
		})
	}
}
