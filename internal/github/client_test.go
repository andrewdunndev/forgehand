package github

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.com/dunn.dev/forgehand/internal/config"
)

// appServer answers as GitHub does to an App installation and its scale set
// service, and records the body of each request by path.
type appServer struct {
	*httptest.Server
	mu     sync.Mutex
	bodies map[string]map[string]any
}

func newAppServer(t *testing.T) *appServer {
	t.Helper()
	s := &appServer{bodies: map[string]map[string]any{}}
	expires := time.Now().Add(time.Hour)
	part := func(v string) string { return base64.RawURLEncoding.EncodeToString([]byte(v)) }
	adminToken := part(`{"alg":"none"}`) + "." + part(fmt.Sprintf(`{"exp":%d}`, expires.Unix())) + "."
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.mu.Lock()
		s.bodies[r.URL.Path] = body
		s.mu.Unlock()
		reply := func(status int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(v)
		}
		switch p := r.URL.Path; {
		case strings.HasSuffix(p, "/app/installations/42/access_tokens"), strings.HasSuffix(p, "/runners/registration-token"):
			reply(http.StatusCreated, map[string]any{"token": "t", "expires_at": expires})
		case strings.HasSuffix(p, "/actions/runner-registration"):
			reply(http.StatusOK, map[string]any{"url": s.URL, "token": adminToken})
		case strings.HasSuffix(p, "/7/generatejitconfig"):
			reply(http.StatusOK, map[string]any{"encodedJITConfig": "blob", "runner": map[string]any{"id": 5}})
		case strings.HasSuffix(p, "/7/sessions"):
			reply(http.StatusOK, map[string]any{"ownerName": body["ownerName"]})
		default:
			reply(http.StatusNotFound, nil)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *appServer) body(suffix string) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, b := range s.bodies {
		if strings.HasSuffix(p, suffix) {
			return b
		}
	}
	return nil
}

func appConfig(t *testing.T, url string, key []byte) config.ScaleSet {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.pem")
	if err := os.WriteFile(path, key, 0o600); err != nil {
		t.Fatal(err)
	}
	return config.ScaleSet{URL: url, GitHubApp: config.GitHubApp{ClientID: "Iv1.example", InstallationID: 42, PrivateKeyPath: path}}
}

func testKey(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
}

// Every job event names the runner, and a slot is found by its VM's name, so a
// JIT config minted under another name loses the job.
func TestClientMintsAndPollsAsTheInstallation(t *testing.T) {
	srv := newAppServer(t)
	api, err := New(appConfig(t, srv.URL+"/owner/repo", testKey(t)), "v1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	jit, err := api.GenerateJitRunnerConfig(ctx, "vm-1", 7)
	if err != nil {
		t.Fatal(err)
	}
	if got := srv.body("/generatejitconfig")["name"]; got != "vm-1" || jit.EncodedJITConfig != "blob" {
		t.Errorf("minted %q for a runner named %v, want vm-1", jit.EncodedJITConfig, got)
	}

	sess, err := api.MessageSessionClient(ctx, 7, "host-example")
	if err != nil {
		t.Fatal(err)
	}
	if got := sess.Session().OwnerName; got != "host-example" {
		t.Errorf("session owner = %q, want host-example", got)
	}
}

func TestNewRefusesAKeyItCannotUse(t *testing.T) {
	cfg := appConfig(t, "https://github.com/owner/repo", testKey(t))
	cfg.GitHubApp.PrivateKeyPath += ".gone"
	if _, err := New(cfg, "v1"); err == nil || !strings.Contains(err.Error(), "github_app.private_key_path") {
		t.Errorf("missing key: err = %v, want one naming the config key", err)
	}
	if api, err := New(appConfig(t, "https://github.com/owner/repo", nil), "v1"); err == nil || api != nil {
		t.Errorf("empty key: = %v, %v; want an error", api, err)
	}
}
