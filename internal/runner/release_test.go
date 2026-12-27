package runner

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/actions/scaleset"

	"gitlab.com/dunn.dev/forgehand/internal/fleettest"
	"gitlab.com/dunn.dev/forgehand/internal/scaler"
)

// releaseEnv names the root of an unpacked actions runner release that this
// machine can execute.
const releaseEnv = "FORGEHAND_RUNNER_RELEASE"

// TestRunnerRelease holds a real runner release to what this package expects of
// it. The production scripts start its listener, which talks to a stand-in for
// GitHub on localhost.
//
// When only the job or retired subtest fails, suspect the stand-in first: the
// runner may ask GitHub for something new. A marker missing from the assembly
// means that the runner's wording changed.
func TestRunnerRelease(t *testing.T) {
	release := os.Getenv(releaseEnv)
	if release == "" {
		t.Skipf("%s names no unpacked runner release", releaseEnv)
	}

	t.Run("markers", func(t *testing.T) {
		const assembly = "bin/Runner.Listener.dll"
		dll, err := os.ReadFile(filepath.Join(release, assembly))
		if err != nil {
			t.Fatal(err)
		}
		for _, marker := range []string{MarkerListening, MarkerRunning} {
			if !bytes.Contains(dll, utf16le(marker)) {
				t.Errorf("%s no longer contains %q: find the runner's new wording and change the marker in runner.go", assembly, marker)
			}
		}
	})

	t.Run("job", func(t *testing.T) {
		code, events, g := runRelease(t, release, oneJob())
		if code != 0 {
			t.Errorf("exit code %d after a job, want 0", code)
		}
		for event, marker := range map[string]string{"listening": MarkerListening, "running": MarkerRunning} {
			if !strings.Contains(","+events+",", ","+event+",") {
				t.Errorf("the runner never printed %q", marker)
			}
		}
		var detail limitedBuffer
		if _, err := shellRunner(g).session(t.Context(), &fleettest.FakeInstance{ID: "vm-1"}, detailScript(g.dir), nil, &detail); err != nil || detail.String() == "" {
			t.Errorf("no diagnostic log where detailScript looks for it: %v", err)
		}
	})

	t.Run("retired", func(t *testing.T) {
		code, _, _ := runRelease(t, release, refuseVersion)
		if code != scaler.ExitVersionRetired {
			t.Errorf("exit code %d when GitHub refuses the version, want %d", code, scaler.ExitVersionRetired)
		}
	})
}

// runRelease starts a copy of the release's listener as production does and
// returns its exit code and the hooks it fired.
func runRelease(t *testing.T, release string, message http.HandlerFunc) (int, string, *shellGuest) {
	t.Helper()
	g := newShellGuest(t, "")
	// The runner is a guest of this machine: it gets none of its environment.
	// .NET otherwise wants libicu, which a small image lacks.
	g.env = []string{"HOME=" + t.TempDir(), "DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=1"}
	bin := filepath.Join(g.dir, "bin")
	if err := os.RemoveAll(bin); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(bin, os.DirFS(filepath.Join(release, "bin"))); err != nil {
		t.Fatal(err)
	}
	useTarget(t, g.serve)

	r := shellRunner(g)
	r.jit = jitBlob(jitConfig(t, githubStandIn(t, message)))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	hl := &hookLog{}
	code, err := r.Run(ctx, &fleettest.FakeInstance{ID: "vm-1"}, "vm-1", hl.hooks())
	log, _ := os.ReadFile(filepath.Join(g.dir, "runner.log"))
	t.Logf("runner.log:\n%s", log)
	if err != nil {
		t.Fatalf("the runner did not finish: %v", err)
	}
	return code, strings.Join(hl.list(), ","), g
}

// jitBlob is a JIT that hands out one ready-made configuration.
type jitBlob string

func (b jitBlob) GenerateJitRunnerConfig(context.Context, string, int) (*scaleset.RunnerScaleSetJitRunnerConfig, error) {
	return &scaleset.RunnerScaleSetJitRunnerConfig{EncodedJITConfig: string(b)}, nil
}

// jitConfig is the blob GitHub mints: the runner's configuration files by name.
func jitConfig(t *testing.T, url string) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	// .NET takes each number at its full width only.
	half := func(n *big.Int) []byte { return n.FillBytes(make([]byte, key.Size()/2)) }
	files := map[string]any{
		".runner": map[string]any{
			"AgentId": 1, "AgentName": "vm-1", "PoolId": 1, "PoolName": "Default", "WorkFolder": "_work",
			"Ephemeral": true, "DisableUpdate": true, "UseV2Flow": true, "ServerUrl": url, "ServerUrlV2": url,
		},
		".credentials": map[string]any{
			"Scheme": "OAuth",
			"Data":   map[string]string{"clientId": "vm-1", "authorizationUrl": url + "token"},
		},
		".credentials_rsaparams": map[string][]byte{
			"modulus": key.N.Bytes(), "exponent": big.NewInt(int64(key.E)).Bytes(),
			"d": key.D.FillBytes(make([]byte, key.Size())),
			"p": half(key.Primes[0]), "q": half(key.Primes[1]),
			"dp": half(key.Precomputed.Dp), "dq": half(key.Precomputed.Dq), "inverseQ": half(key.Precomputed.Qinv),
		},
	}
	blob := map[string][]byte{}
	for name, content := range files {
		if blob[name], err = json.Marshal(content); err != nil {
			t.Fatal(err)
		}
	}
	b, err := json.Marshal(blob)
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

// githubStandIn answers the few requests a listener makes and returns its URL.
// message answers the listener's poll for work.
func githubStandIn(t *testing.T, message http.HandlerFunc) string {
	t.Helper()
	const id = "11111111-1111-1111-1111-111111111111"
	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, map[string]any{"access_token": "none", "token_type": "bearer", "expires_in": 3600})
	})
	mux.HandleFunc("POST /session", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, map[string]any{"sessionId": id, "ownerName": "vm-1"})
	})
	mux.HandleFunc("DELETE /session", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /message", message)
	mux.HandleFunc("POST /acquirejob", func(w http.ResponseWriter, r *http.Request) {
		reply(w, http.StatusOK, map[string]any{
			"messageType": "RunnerJobRequest", "jobId": id, "jobDisplayName": "build", "requestId": 1,
			"plan": map[string]any{"planId": id, "planType": "actions", "version": 1},
			"resources": map[string]any{"endpoints": []any{map[string]any{
				"name": "SystemVssConnection", "url": "http://" + r.Host + "/",
				"authorization": map[string]any{"scheme": "OAuth", "parameters": map[string]string{}},
			}}},
		})
	})
	// The job is gone by the time the listener renews it, right after it has
	// announced it, so no worker starts.
	mux.HandleFunc("POST /renewjob", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusNotFound, map[string]any{"source": "actions-run-service", "statusCode": http.StatusNotFound, "errorMessage": "gone"})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		t.Logf("the stand-in for GitHub does not know %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL + "/"
}

// oneJob offers a job on the first poll and holds every later one open.
func oneJob() http.HandlerFunc {
	var polls atomic.Int32
	return func(w http.ResponseWriter, r *http.Request) {
		if polls.Add(1) > 1 {
			<-r.Context().Done()
			return
		}
		body, _ := json.Marshal(map[string]string{"runner_request_id": "1", "run_service_url": "http://" + r.Host + "/"})
		reply(w, http.StatusOK, map[string]any{"messageId": 1, "messageType": "RunnerJobRequest", "body": string(body)})
	}
}

func refuseVersion(w http.ResponseWriter, _ *http.Request) {
	reply(w, http.StatusForbidden, map[string]any{"source": "actions-broker-listener", "errorKind": "RunnerVersionTooOld", "statusCode": http.StatusForbidden, "errorMessage": "too old"})
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// utf16le is s as .NET assemblies store string literals.
func utf16le(s string) []byte {
	b, _ := binary.Append(nil, binary.LittleEndian, utf16.Encode([]rune(s)))
	return b
}
