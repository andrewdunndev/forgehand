package vmtest

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"
	"github.com/google/uuid"

	"gitlab.com/dunn.dev/forgehand/internal/config"
	"gitlab.com/dunn.dev/forgehand/internal/github"
	"gitlab.com/dunn.dev/forgehand/internal/runner"
)

// standIn is as much of GitHub as the daemon and a runner talk to. The daemon
// reaches it unmodified, through a proxy and a certificate made for the run.
// A guest reaches it over plain HTTP at the host's end of its SSH session.
type standIn struct {
	t      *testing.T
	proxy  string
	ca     string
	appKey string
	// guestPort serves the runners in the guests.
	guestPort int

	mu       sync.Mutex
	set      *scaleset.RunnerScaleSet
	runners  []scaleset.RunnerReference
	jobs     []*job
	messages []message
	// broken runners exit with code 3 before they listen.
	broken bool
	// silent is the address of the guest that stops its SSH server.
	silent string
	// lastID numbers the runners and the messages.
	lastID int
}

type message struct {
	id   int
	body any
}

// job is one workflow job. standIn.mu guards all of it but id.
type job struct {
	id       int64
	acquired bool
	runner   string
	mayEnd   bool
	done     bool
}

func newStandIn(t *testing.T) *standIn {
	t.Helper()
	dir := t.TempDir()
	g := &standIn{t: t, ca: filepath.Join(dir, "ca.pem"), appKey: filepath.Join(dir, "app.pem")}

	app, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, g.appKey, "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(app))

	service := httptest.NewUnstartedServer(g.service())
	service.TLS = &tls.Config{Certificates: []tls.Certificate{certificate(t, g.ca)}}
	service.EnableHTTP2 = true
	service.StartTLS()
	t.Cleanup(service.Close)

	proxy := httptest.NewServer(tunnel(service.Listener.Addr().String()))
	t.Cleanup(proxy.Close)
	g.proxy = proxy.URL

	guests := httptest.NewUnstartedServer(g.guests())
	_ = guests.Listener.Close()
	if guests.Listener, err = net.Listen("tcp4", ":0"); err != nil {
		t.Fatal(err)
	}
	guests.Start()
	t.Cleanup(guests.Close)
	g.guestPort = guests.Listener.Addr().(*net.TCPAddr).Port
	return g
}

// queue adds a job and offers it to the scale set.
func (g *standIn) queue() *job {
	g.mu.Lock()
	defer g.mu.Unlock()
	j := &job{id: int64(len(g.jobs) + 1)}
	g.jobs = append(g.jobs, j)
	g.send(scaleset.JobAvailable{JobMessageBase: about(scaleset.MessageTypeJobAvailable, j)})
	return j
}

// finish lets j end, which it does once its runner hears of it.
func (g *standIn) finish(j *job) {
	g.mu.Lock()
	defer g.mu.Unlock()
	j.mayEnd = true
}

func (g *standIn) breakRunners() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.broken = true
}

func (g *standIn) silence(guest string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.silent = guest
}

// declined reports whether the daemon has read the offer of j and left j.
func (g *standIn) declined(j *job) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return !j.acquired && !slices.ContainsFunc(g.messages, func(m message) bool {
		offer, ok := m.body.(scaleset.JobAvailable)
		return ok && offer.RunnerRequestID == j.id
	})
}

// runner is the name of the runner that took j, or empty.
func (g *standIn) runner(j *job) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return j.runner
}

func (g *standIn) done(j *job) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return j.done
}

func about(kind scaleset.MessageType, j *job) scaleset.JobMessageBase {
	return scaleset.JobMessageBase{JobMessageType: scaleset.JobMessageType{MessageType: kind}, RunnerRequestID: j.id}
}

// send queues a message for the daemon. The caller holds mu.
func (g *standIn) send(body any) {
	g.lastID++
	g.messages = append(g.messages, message{id: g.lastID, body: body})
}

// registered is the index of a runner that has a JIT config, or -1. The caller
// holds mu.
func (g *standIn) registered(name string) int {
	return slices.IndexFunc(g.runners, func(ref scaleset.RunnerReference) bool { return ref.Name == name })
}

// statistics counts the jobs the scale set holds. The caller holds mu.
func (g *standIn) statistics() *scaleset.RunnerScaleSetStatistic {
	s := &scaleset.RunnerScaleSetStatistic{}
	for _, j := range g.jobs {
		if j.acquired && !j.done {
			s.TotalAssignedJobs++
		}
	}
	return s
}

// hold keeps a request open until ready, which runs with mu held, returns
// true. It returns false once limit passed, the client left or the test ended.
func (g *standIn) hold(r *http.Request, limit time.Duration, ready func() bool) bool {
	for end := time.Now().Add(limit); time.Now().Before(end); {
		g.mu.Lock()
		ok := ready()
		g.mu.Unlock()
		if ok {
			return true
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-r.Context().Done():
			return false
		case <-g.t.Context().Done():
			return false
		}
	}
	return false
}

// service answers the daemon.
func (g *standIn) service() http.Handler {
	const (
		tenant  = "/tenant"
		sets    = tenant + "/_apis/runtime/runnerscalesets"
		runners = tenant + "/_apis/distributedtask/pools/0/agents"
		queue   = "/queue"
	)
	mux := http.NewServeMux()
	// locked serves pattern with mu held.
	locked := func(pattern string, h http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			g.mu.Lock()
			defer g.mu.Unlock()
			h(w, r)
		})
	}
	token := func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusCreated, map[string]any{"token": "none", "expires_at": time.Now().Add(time.Hour)})
	}
	mux.HandleFunc("POST /app/installations/{id}/access_tokens", token)
	mux.HandleFunc("POST /repos/{owner}/{repo}/actions/runners/registration-token", token)
	mux.HandleFunc("POST /actions/runner-registration", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, map[string]any{"url": "https://github.com" + tenant, "token": adminToken()})
	})
	locked("GET "+sets, func(w http.ResponseWriter, _ *http.Request) {
		found := []*scaleset.RunnerScaleSet{}
		if g.set != nil {
			found = append(found, g.set)
		}
		reply(w, http.StatusOK, map[string]any{"count": len(found), "value": found})
	})
	locked("POST "+sets, func(w http.ResponseWriter, r *http.Request) {
		set := &scaleset.RunnerScaleSet{}
		if !decode(w, r, set) {
			return
		}
		set.ID = 1
		g.set = set
		reply(w, http.StatusOK, set)
	})
	locked("POST "+sets+"/1/sessions", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, scaleset.RunnerScaleSetSession{
			SessionID: uuid.New(), RunnerScaleSet: g.set, Statistics: g.statistics(),
			MessageQueueURL: "https://github.com" + queue, MessageQueueAccessToken: "none",
		})
	})
	mux.HandleFunc("DELETE "+sets+"/1/sessions/{id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	locked("POST "+sets+"/1/acquirejobs", func(w http.ResponseWriter, r *http.Request) {
		var ids []int64
		if !decode(w, r, &ids) {
			return
		}
		for _, j := range g.jobs {
			if !j.acquired && slices.Contains(ids, j.id) {
				j.acquired = true
				g.send(scaleset.JobAssigned{JobMessageBase: about(scaleset.MessageTypeJobAssigned, j)})
			}
		}
		reply(w, http.StatusOK, map[string]any{"count": len(ids), "value": ids})
	})
	locked("POST "+sets+"/1/generatejitconfig", func(w http.ResponseWriter, r *http.Request) {
		var want scaleset.RunnerScaleSetJitRunnerSetting
		if !decode(w, r, &want) {
			return
		}
		g.lastID++
		minted := scaleset.RunnerReference{ID: g.lastID, Name: want.Name, RunnerScaleSetID: 1}
		g.runners = append(g.runners, minted)
		jit := fmt.Sprintf("%d/%s", g.guestPort, want.Name)
		if g.broken {
			jit = "broken"
		}
		reply(w, http.StatusOK, scaleset.RunnerScaleSetJitRunnerConfig{Runner: &minted, EncodedJITConfig: jit})
	})
	locked("GET "+runners, func(w http.ResponseWriter, r *http.Request) {
		found := []scaleset.RunnerReference{}
		if i := g.registered(r.URL.Query().Get("agentName")); i >= 0 {
			found = append(found, g.runners[i])
		}
		reply(w, http.StatusOK, scaleset.RunnerReferenceList{Count: len(found), RunnerReferences: found})
	})
	// GitHub refuses to remove a runner that has a job. This does not.
	locked("DELETE "+runners+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		g.runners = slices.DeleteFunc(g.runners, func(ref scaleset.RunnerReference) bool { return strconv.Itoa(ref.ID) == r.PathValue("id") })
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET "+queue, func(w http.ResponseWriter, r *http.Request) {
		var next map[string]any
		if !g.hold(r, 20*time.Second, func() bool {
			if len(g.messages) == 0 {
				return false
			}
			body, _ := json.Marshal([]any{g.messages[0].body})
			next = map[string]any{
				"messageId": g.messages[0].id, "messageType": "RunnerScaleSetJobMessages",
				"body": string(body), "statistics": g.statistics(),
			}
			return true
		}) {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		reply(w, http.StatusOK, next)
	})
	locked("DELETE "+queue+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		g.messages = slices.DeleteFunc(g.messages, func(m message) bool { return strconv.Itoa(m.id) == r.PathValue("id") })
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/", g.unknown)
	return mux
}

// guests answers runnerScript, which waits for a job and then for its end.
func (g *standIn) guests() http.Handler {
	mux := http.NewServeMux()
	// next holds the request until some job of the scale set passes ready.
	next := func(pattern string, ready func(j *job, runner string) bool) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			name := r.PathValue("runner")
			if !g.hold(r, time.Hour, func() bool {
				return g.registered(name) >= 0 &&
					slices.ContainsFunc(g.jobs, func(j *job) bool { return ready(j, name) })
			}) {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})
	}
	next("GET /{runner}/job", func(j *job, runner string) bool {
		if !j.acquired || j.runner != "" {
			return false
		}
		j.runner = runner
		g.send(scaleset.JobStarted{RunnerName: runner, JobMessageBase: about(scaleset.MessageTypeJobStarted, j)})
		return true
	})
	next("GET /{runner}/end", func(j *job, runner string) bool {
		if !j.mayEnd || j.runner != runner {
			return false
		}
		j.done = true
		g.send(scaleset.JobCompleted{RunnerName: runner, Result: "succeeded", JobMessageBase: about(scaleset.MessageTypeJobCompleted, j)})
		return true
	})
	mux.HandleFunc("GET /silence", func(w http.ResponseWriter, r *http.Request) {
		guest, _, _ := net.SplitHostPort(r.RemoteAddr)
		if !g.hold(r, time.Hour, func() bool { return g.silent == guest }) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	mux.HandleFunc("/", g.unknown)
	return mux
}

// watchSSH is a command for a guest, which then stops its SSH server once
// silent names it. Nothing outside the guest can do that: only the plugin has a
// key to it.
func (g *standIn) watchSSH() string {
	return fmt.Sprintf(`systemd-run --quiet sh -c "curl -fsS http://${SSH_CONNECTION%%%% *}:%d/silence && systemctl stop sshd.socket sshd.service"`, g.guestPort)
}

func (g *standIn) unknown(w http.ResponseWriter, r *http.Request) {
	g.t.Logf("the stand-in for GitHub does not know %s %s%s", r.Method, r.Host, r.URL.Path)
	http.NotFound(w, r)
}

// runnerScript replaces the actions runner's listener in a guest and runs one
// job. The SSH session and the JIT config lead it to the stand-in.
const runnerScript = `#!/bin/sh
[ "$ACTIONS_RUNNER_INPUT_JITCONFIG" != broken ] || exit 3
url=http://${SSH_CONNECTION%% *}:$ACTIONS_RUNNER_INPUT_JITCONFIG
echo "` + runner.MarkerListening + `"
curl -fsS "$url/job" || exit 1
echo "` + runner.MarkerRunning + ` stand-in"
curl -fsS "$url/end"
`

// tunnel is a proxy that takes every connection to addr.
func tunnel(addr string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		up, err := net.Dial("tcp", addr)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer func() { _ = up.Close() }()
		down, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = down.Close() }()
		_, _ = io.WriteString(down, "HTTP/1.1 200 OK\r\n\r\n")
		go func() {
			_, _ = io.Copy(up, down)
			_ = up.Close()
		}()
		_, _ = io.Copy(down, up)
	}
}

// certificate makes a certificate for GitHub's names and writes it to path,
// where the daemon finds it to trust it.
func certificate(t *testing.T, path string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "stand-in"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		DNSNames: []string{"github.com", "api.github.com"},
		IsCA:     true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, path, "CERTIFICATE", der)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func writePEM(t *testing.T, path, kind string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

// adminToken is a JWT, of which the client reads only the expiry.
func adminToken() string {
	b64 := base64.RawURLEncoding.EncodeToString
	return b64([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + b64(fmt.Appendf(nil, `{"exp":%d}`, time.Now().Add(time.Hour).Unix())) + "." + b64([]byte("none"))
}

func decode(w http.ResponseWriter, r *http.Request, into any) bool {
	if err := json.NewDecoder(r.Body).Decode(into); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// TestStandIn takes one job through the stand-in with the daemon's own GitHub
// client, and with runnerScript run on this machine.
func TestStandIn(t *testing.T) {
	// Go reads the proxy and the certificates once in a process, so with -count
	// each run needs a process of its own.
	const child = "FORGEHAND_STANDIN_CHILD"
	if os.Getenv(child) == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestStandIn$")
		cmd.Env = append(os.Environ(), child+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}

	g := newStandIn(t)
	t.Setenv("HTTPS_PROXY", g.proxy)
	t.Setenv("SSL_CERT_FILE", g.ca)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	api, err := github.New(config.ScaleSet{
		URL:       "https://github.com/owner/repo",
		GitHubApp: config.GitHubApp{ClientID: "stand-in", InstallationID: 1, PrivateKeyPath: g.appKey},
	}, "test")
	if err != nil {
		t.Fatal(err)
	}
	set, err := github.EnsureScaleSet(ctx, api, "set", []string{"label"})
	if err != nil {
		t.Fatal(err)
	}
	if again, err := github.EnsureScaleSet(ctx, api, "set", []string{"label"}); err != nil || again.ID != set.ID {
		t.Fatalf("a second lookup found %+v, %v, want set %d", again, err, set.ID)
	}
	session, err := api.MessageSessionClient(ctx, set.ID, "owner")
	if err != nil {
		t.Fatal(err)
	}

	last := 0
	next := func(assigned int) *scaleset.RunnerScaleSetMessage {
		t.Helper()
		m, err := session.GetMessage(ctx, last, 1)
		if err != nil || m == nil {
			t.Fatalf("no message: %v", err)
		}
		if m.Statistics.TotalAssignedJobs != assigned {
			t.Errorf("message %d counts %d assigned jobs, want %d", m.MessageID, m.Statistics.TotalAssignedJobs, assigned)
		}
		last = m.MessageID
		if err := session.DeleteMessage(ctx, last); err != nil {
			t.Fatal(err)
		}
		return m
	}

	j := g.queue()
	if m := next(0); len(m.JobAvailableMessages) != 1 || m.JobAvailableMessages[0].RunnerRequestID != j.id {
		t.Fatalf("the queued job was not offered: %+v", m)
	}
	if _, err := session.AcquireJobs(ctx, []int64{j.id}); err != nil {
		t.Fatal(err)
	}
	if m := next(1); len(m.JobAssignedMessages) != 1 {
		t.Fatalf("the acquired job was not assigned: %+v", m)
	}

	jit, err := api.GenerateJitRunnerConfig(ctx, "vm-1", set.ID)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	listener := exec.CommandContext(ctx, "sh", "-c", runnerScript)
	listener.Env = append(os.Environ(), "SSH_CONNECTION=127.0.0.1 1 127.0.0.1 22", "ACTIONS_RUNNER_INPUT_JITCONFIG="+jit.EncodedJITConfig)
	listener.Stdout, listener.Stderr = &out, &out
	if err := listener.Start(); err != nil {
		t.Fatal(err)
	}
	if m := next(1); len(m.JobStartedMessages) != 1 || g.runner(j) != "vm-1" {
		t.Fatalf("the runner did not take the job: %+v", m)
	}
	if g.done(j) {
		t.Error("the job ended before it was told to")
	}
	g.finish(j)
	if err := listener.Wait(); err != nil {
		t.Errorf("the runner script failed: %v", err)
	}
	if want := runner.MarkerListening + "\n" + runner.MarkerRunning + " stand-in\n"; out.String() != want {
		t.Errorf("the runner script printed %q, want %q", out.String(), want)
	}
	if m := next(0); len(m.JobCompletedMessages) != 1 || m.JobCompletedMessages[0].RunnerName != "vm-1" || !g.done(j) {
		t.Fatalf("the job did not complete: %+v", m)
	}
	ref, err := api.GetRunnerByName(ctx, "vm-1")
	if err != nil || ref == nil || ref.Name != "vm-1" {
		t.Fatalf("looking up the runner gave %+v, %v", ref, err)
	}
	if err := api.RemoveRunner(ctx, int64(ref.ID)); err != nil {
		t.Fatal(err)
	}
	if ref, err := api.GetRunnerByName(ctx, "vm-1"); err != nil || ref != nil {
		t.Errorf("the removed runner is still there: %+v, %v", ref, err)
	}
	if err := session.Close(ctx); err != nil {
		t.Error(err)
	}
}
