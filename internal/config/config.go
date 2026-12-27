package config

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/BurntSushi/toml"
	"github.com/hashicorp/go-hclog"
	"gitlab.com/gitlab-org/fleeting/taskscaler/cron"
)

const (
	defaultShutdownTimeout        = 30
	defaultListenTimeout          = Duration(3 * time.Minute)
	defaultIdleTimeout            = Duration(5 * time.Minute)
	defaultInstanceAcquireTimeout = Duration(15 * time.Minute)
)

var rejectedKeys = map[string]string{
	"capacity_per_instance":        "forgehand runs one JIT runner per VM; remove this key",
	"max_use_count":                "forgehand runs one JIT runner per VM; remove this key",
	"delete_instances_on_shutdown": "forgehand always deletes the VMs when it stops; remove this key",
	"password":                     "secrets reach forgehand only as key files; remove this key and use key_path",
}

type Config struct {
	LogLevel        string     `toml:"log_level"`
	ListenAddress   string     `toml:"listen_address"`
	ShutdownTimeout Seconds    `toml:"shutdown_timeout"`
	ScaleSets       []ScaleSet `toml:"scalesets"`
}

type Seconds int

func (s *Seconds) UnmarshalTOML(v any) error {
	n, ok := v.(int64)
	if !ok {
		return fmt.Errorf("use integer seconds, for example 30; got %v", v)
	}
	*s = Seconds(n)
	return nil
}

type Duration time.Duration

func (d *Duration) UnmarshalTOML(v any) error {
	str, ok := v.(string)
	if !ok {
		return fmt.Errorf("got %v; use a string such as \"3m\"", v)
	}
	parsed, err := time.ParseDuration(str)
	if err != nil {
		return fmt.Errorf("invalid duration %q; use a string such as \"3m\"", str)
	}
	*d = Duration(parsed)
	return nil
}

type ScaleSet struct {
	Name       string     `toml:"name"`
	URL        string     `toml:"url"`
	Labels     []string   `toml:"labels"`
	GitHubApp  GitHubApp  `toml:"github_app"`
	Runner     Runner     `toml:"runner"`
	Autoscaler Autoscaler `toml:"autoscaler"`
}

type GitHubApp struct {
	ClientID       string `toml:"client_id"`
	InstallationID int64  `toml:"installation_id"`
	PrivateKeyPath string `toml:"private_key_path"`
}

type Runner struct {
	Dir           string   `toml:"dir"`
	ListenTimeout Duration `toml:"listen_timeout"`
	IdleTimeout   Duration `toml:"idle_timeout"`
}

type Autoscaler struct {
	Plugin                      string          `toml:"plugin"`
	PluginConfig                map[string]any  `toml:"plugin_config"`
	ConnectorConfig             ConnectorConfig `toml:"connector_config"`
	Policy                      []Policy        `toml:"policy"`
	MaxInstances                int             `toml:"max_instances"`
	InstanceReadyCommand        string          `toml:"instance_ready_command"`
	InstanceAcquireTimeout      Duration        `toml:"instance_acquire_timeout"`
	UpdateInterval              Duration        `toml:"update_interval"`
	UpdateIntervalWhenExpecting Duration        `toml:"update_interval_when_expecting"`
	DeletionRetryInterval       Duration        `toml:"deletion_retry_interval"`
	ShutdownDeletionInterval    Duration        `toml:"shutdown_deletion_interval"`
	ShutdownDeletionRetries     int             `toml:"shutdown_deletion_retries"`
	FailureThreshold            int             `toml:"failure_threshold"`
	ScaleThrottle               ScaleThrottle   `toml:"scale_throttle"`
}

type ConnectorConfig struct {
	OS                   string   `toml:"os"`
	Arch                 string   `toml:"arch"`
	Protocol             string   `toml:"protocol"`
	ProtocolPort         int      `toml:"protocol_port"`
	Username             string   `toml:"username"`
	KeyPath              string   `toml:"key_path"`
	UseStaticCredentials bool     `toml:"use_static_credentials"`
	Keepalive            Duration `toml:"keepalive"`
	Timeout              Duration `toml:"timeout"`
	UseExternalAddr      bool     `toml:"use_external_addr"`
}

type Policy struct {
	Periods          []string `toml:"periods"`
	Timezone         string   `toml:"timezone"`
	IdleCount        int      `toml:"idle_count"`
	IdleTime         Duration `toml:"idle_time"`
	ScaleFactor      float64  `toml:"scale_factor"`
	ScaleFactorLimit int      `toml:"scale_factor_limit"`
	PreemptiveMode   *bool    `toml:"preemptive_mode"`
}

type ScaleThrottle struct {
	Limit int `toml:"limit"`
	Burst int `toml:"burst"`
}

func (c *Config) ShutdownDuration() time.Duration {
	return time.Duration(c.ShutdownTimeout) * time.Second
}

func (p Policy) PreemptiveModeEnabled() bool {
	if p.PreemptiveMode == nil {
		return p.IdleCount > 0
	}
	return *p.PreemptiveMode
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

func Parse(data []byte) (*Config, error) {
	cfg := &Config{
		LogLevel:        "info",
		ShutdownTimeout: defaultShutdownTimeout,
	}

	raw := map[string]toml.Primitive{}
	md, err := toml.Decode(string(data), &raw)
	if err != nil {
		return nil, err
	}
	errs := decodeTable(&md, raw, reflect.ValueOf(cfg).Elem(), "")
	for i := range cfg.ScaleSets {
		cfg.ScaleSets[i].setDefaults()
	}
	if err := errors.Join(append(errs, cfg.validate())...); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (s *ScaleSet) setDefaults() {
	if s.Runner.ListenTimeout == 0 {
		s.Runner.ListenTimeout = defaultListenTimeout
	}
	if s.Runner.IdleTimeout == 0 {
		s.Runner.IdleTimeout = defaultIdleTimeout
	}
	if s.Autoscaler.InstanceAcquireTimeout == 0 {
		s.Autoscaler.InstanceAcquireTimeout = defaultInstanceAcquireTimeout
	}
}

// decodeTable decodes each key of a table on its own, because toml.Decode stops
// at the first value it cannot use. at is the path of the table, dot included.
func decodeTable(md *toml.MetaData, raw map[string]toml.Primitive, table reflect.Value, at string) []error {
	var errs []error
	for _, key := range slices.Sorted(maps.Keys(raw)) {
		field, path := fieldByKey(table, key), at+key
		if !field.IsValid() {
			msg, ok := rejectedKeys[key]
			if !ok {
				msg = "unknown key; remove it"
			}
			errs = append(errs, fmt.Errorf("%s: %s", path, msg))
			continue
		}
		var err error
		switch {
		case field.Kind() == reflect.Struct:
			var sub map[string]toml.Primitive
			if err = md.PrimitiveDecode(raw[key], &sub); err == nil {
				errs = append(errs, decodeSubtable(md, sub, field, path)...)
			}
		case field.Kind() == reflect.Slice && field.Type().Elem().Kind() == reflect.Struct:
			var subs []map[string]toml.Primitive
			if err = md.PrimitiveDecode(raw[key], &subs); err == nil {
				field.Set(reflect.MakeSlice(field.Type(), len(subs), len(subs)))
				for i, sub := range subs {
					errs = append(errs, decodeSubtable(md, sub, field.Index(i), fmt.Sprintf("%s[%d]", path, i))...)
				}
			}
		default:
			value := reflect.New(field.Type())
			if err = md.PrimitiveDecode(raw[key], value.Interface()); err == nil {
				field.Set(value.Elem())
			}
		}
		if err != nil {
			// The library's prefix gives the line of the last scale set that has the key.
			_, msg, ok := strings.Cut(err.Error(), "): ")
			if !ok {
				msg = err.Error()
			}
			errs = append(errs, fmt.Errorf("%s: %s", path, msg))
		}
	}
	return errs
}

// decodeSubtable refuses a value that is not a table: the library decodes one
// into a nil map without an error.
func decodeSubtable(md *toml.MetaData, raw map[string]toml.Primitive, table reflect.Value, path string) []error {
	if raw == nil {
		return []error{fmt.Errorf("%s: must be a table", path)}
	}
	return decodeTable(md, raw, table, path+".")
}

// fieldByKey ignores case when no field has the exact key, as toml.Decode does.
func fieldByKey(table reflect.Value, key string) reflect.Value {
	var found reflect.Value
	for f, v := range table.Fields() {
		name := f.Tag.Get("toml")
		if name == key {
			return v
		}
		if strings.EqualFold(name, key) {
			found = v
		}
	}
	return found
}

func (c *Config) validate() error {
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if hclog.LevelFromString(c.LogLevel) == hclog.NoLevel {
		fail("log_level %q is not one of trace, debug, info, warn, error", c.LogLevel)
	}
	if c.ShutdownTimeout <= 0 {
		fail("shutdown_timeout: must be positive integer seconds, for example 30")
	}
	if len(c.ScaleSets) == 0 {
		fail("scalesets: at least one [[scalesets]] entry is required")
	}

	seen := map[string]bool{}
	prefixOwner := map[string]string{}
	for i := range c.ScaleSets {
		s := &c.ScaleSets[i]
		at := fmt.Sprintf("scalesets[%d]", i)
		if s.Name != "" {
			at = fmt.Sprintf("scalesets[%d] %q", i, s.Name)
		}
		s.validate(at, fail)
		if s.Name != "" {
			if seen[s.Name] {
				fail("%s: duplicate scale set name; each [[scalesets]] name must be unique", at)
			}
			seen[s.Name] = true
		}
		if p, ok := s.Autoscaler.PluginConfig["name_prefix"].(string); ok && p != "" {
			if other, dup := prefixOwner[p]; dup {
				fail("%s: name_prefix %q is already used by scale set %s; the plugin tags VMs by prefix, so each scale set needs its own", at, p, other)
			} else {
				prefixOwner[p] = at
			}
		}
	}
	return errors.Join(errs...)
}

func (s *ScaleSet) validate(at string, fail func(string, ...any)) {
	if s.Name == "" {
		fail("%s: name is required", at)
	} else if !safeSegment(s.Name) {
		fail("%s: name becomes a state directory name and must be one path segment: not \".\" or \"..\", with no \"/\" or backslash and no control characters", at)
	}
	if !repositoryURL(s.URL) {
		fail("%s: url must be https://github.com/<owner>/<repo>, for example https://github.com/owner/repo", at)
	}
	if len(s.Labels) == 0 {
		fail("%s: labels is required, for example [\"self-hosted\", \"linux\"]", at)
	}
	for _, l := range s.Labels {
		if strings.TrimSpace(l) == "" {
			fail("%s: labels must not contain an empty label", at)
		}
	}
	if s.GitHubApp.ClientID == "" {
		fail("%s: github_app.client_id is required", at)
	}
	if s.GitHubApp.InstallationID <= 0 {
		fail("%s: github_app.installation_id is required", at)
	}
	if s.GitHubApp.PrivateKeyPath == "" {
		fail("%s: github_app.private_key_path is required", at)
	}
	if s.Runner.Dir == "" {
		fail("%s: runner.dir is required: the directory of the actions runner in the guest image", at)
	}
	if s.Runner.ListenTimeout < 0 || s.Runner.IdleTimeout < 0 {
		fail("%s: runner timeouts must be positive durations such as \"3m\"", at)
	}

	a := s.Autoscaler
	if a.Plugin == "" {
		fail("%s: autoscaler.plugin is required: a fleeting plugin path, name or OCI reference", at)
	}
	if a.MaxInstances <= 0 {
		fail("%s: autoscaler.max_instances is required and must be positive", at)
	}
	if a.ConnectorConfig.UseStaticCredentials && a.ConnectorConfig.KeyPath == "" {
		fail("%s: connector_config.use_static_credentials needs connector_config.key_path, the guest private key; or remove use_static_credentials to let the plugin generate a key", at)
	}
	if a.ConnectorConfig.UseStaticCredentials && a.ConnectorConfig.Username == "" {
		fail("%s: connector_config.use_static_credentials needs connector_config.username, the guest account the key logs in as", at)
	}
	for i, p := range a.Policy {
		if err := p.validate(); err != nil {
			fail("%s: autoscaler.policy[%d]: %w", at, i, err)
		}
	}
}

// validate finds the schedule errors taskscaler would report only once it
// runs, when ending it again waits for the jobs of restored instances and then
// deletes those instances.
func (p Policy) validate() error {
	periods := p.Periods
	if len(periods) == 0 {
		periods = []string{"* * * * *"}
	}
	for _, period := range periods {
		if _, err := cron.Parse(period, p.Timezone); err != nil {
			return err
		}
	}
	return nil
}

// repositoryURL reports whether raw is https://github.com/<owner>/<repo>:
// exactly two path segments, no userinfo, query, fragment, trailing slash or .git.
func repositoryURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host != "github.com" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#") {
		return false
	}
	owner, repo, ok := strings.Cut(strings.TrimPrefix(u.EscapedPath(), "/"), "/")
	return ok && owner != "" && repo != "" && !strings.Contains(repo, "/") && !strings.HasSuffix(repo, ".git")
}

// safeSegment reports whether name is usable as one directory name.
func safeSegment(name string) bool {
	if name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return false
	}
	return !strings.ContainsFunc(name, unicode.IsControl)
}
