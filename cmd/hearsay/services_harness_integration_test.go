//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/telemetry/logtest"
	"github.com/kpenfound/hearsay/internal/window"
)

const (
	e2eControlToken = "e2e-private-service-credential-32bytes"
	serviceEnv      = "HEARSAY_E2E_SERVICE"
)

const restartDelay = 500 * time.Millisecond

var parallelStacks = make(chan struct{}, 4)

var fourServices = []string{"connectors", "distiller", "assert-worker", "api"}

// TestMain runs one real service when this binary is started as its child process.
func TestMain(m *testing.M) {
	if name := os.Getenv(serviceEnv); name != "" {
		os.Exit(serviceProcess(name))
	}
	os.Exit(m.Run())
}

func serviceProcess(name string) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	var args []string
	if err := json.Unmarshal([]byte(os.Getenv("HEARSAY_E2E_ARGS")), &args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	var err error
	if name == "connectors" {
		timeout, parseErr := time.ParseDuration(os.Getenv("HEARSAY_E2E_STAGE_TIMEOUT"))
		if parseErr != nil {
			fmt.Fprintln(os.Stderr, parseErr)
			return 2
		}
		err = runConnectorsWithClock(ctx, args, os.Stdout, os.Stderr, httpClock{os.Getenv("HEARSAY_E2E_CLOCK")}, timeout)
	} else {
		err = run(ctx, append([]string{name}, args...), os.Stdout, os.Stderr)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

type httpClock struct{ url string }

func (c httpClock) Now() time.Time {
	resp, err := http.Get(c.url + "/now")
	if err != nil {
		return time.Now()
	}
	defer func() { _ = resp.Body.Close() }()
	var now time.Time
	if json.NewDecoder(resp.Body).Decode(&now) != nil {
		return time.Now()
	}
	return now
}

func (c httpClock) Wait(ctx context.Context, until time.Time) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url+"/wait?until="+url.QueryEscape(until.Format(time.RFC3339Nano)), nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	return ctx.Err()
}

func serveClock(t *testing.T, clock window.Clock) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/wait" {
			until, err := time.Parse(time.RFC3339Nano, r.URL.Query().Get("until"))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if err := clock.Wait(r.Context(), until); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
			}
			return
		}
		_ = json.NewEncoder(w).Encode(clock.Now())
	}))
	t.Cleanup(server.Close)
	return server.URL
}

type wallStepClock struct {
	mu     sync.Mutex
	offset time.Duration
	begun  bool
	admit  chan struct{}
}

func newWallStepClock() *wallStepClock { return &wallStepClock{admit: make(chan struct{})} }

func (c *wallStepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.offset)
}

func (c *wallStepClock) Wait(ctx context.Context, until time.Time) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.admit:
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ahead := until.Sub(time.Now().Add(c.offset)); c.begun && ahead > 0 {
		c.offset += ahead
	}
	c.begun = true
	return nil
}

func (c *wallStepClock) advance() {
	select {
	case c.admit <- struct{}{}:
	default:
	}
}

type postgresProxy struct {
	listener       net.Listener
	target         string
	mu             sync.Mutex
	conns          map[net.Conn]struct{}
	refused        bool
	loseCommit     func()
	live           atomic.Int64
	opened, client atomic.Int64
	executed       atomic.Int64
}

type executions struct {
	header []byte
	skip   int
	typed  bool
}

func (e *executions) count(data []byte) int64 {
	var n int64
	for len(data) > 0 {
		if e.skip > 0 {
			taken := min(e.skip, len(data))
			e.skip -= taken
			data = data[taken:]
			continue
		}
		size := 4
		if e.typed {
			size = 5
		}
		taken := min(size-len(e.header), len(data))
		e.header = append(e.header, data[:taken]...)
		data = data[taken:]
		if len(e.header) < size {
			continue
		}
		e.skip = int(binary.BigEndian.Uint32(e.header[size-4:])) - 4
		if e.typed && (e.header[0] == 'Q' || e.header[0] == 'E') {
			n++
		}
		e.header, e.typed = e.header[:0], true
	}
	return n
}

func newPostgresProxy(t *testing.T, target string) *postgresProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &postgresProxy{listener: listener, target: target, conns: map[net.Conn]struct{}{}}
	var serving sync.WaitGroup
	serving.Add(1)
	go func() {
		defer serving.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			serving.Add(1)
			go func() { defer serving.Done(); p.carry(conn) }()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		p.refuse(true)
		serving.Wait()
	})
	return p
}

func (p *postgresProxy) refuse(refused bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refused = refused
	if refused {
		for conn := range p.conns {
			_ = conn.Close()
		}
	}
}

func (p *postgresProxy) loseNextCommit(lost func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.loseCommit = lost
}

func (p *postgresProxy) takeLostCommit(data []byte) func() {
	if !bytes.Contains(bytes.ToLower(data), []byte("commit\x00")) {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	lost := p.loseCommit
	p.loseCommit = nil
	return lost
}

func (p *postgresProxy) carry(client net.Conn) {
	defer func() { _ = client.Close() }()
	p.mu.Lock()
	if p.refused {
		p.mu.Unlock()
		return
	}
	p.conns[client] = struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.conns, client)
		p.mu.Unlock()
	}()
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer func() { _ = server.Close() }()
	p.opened.Add(1)
	p.live.Add(1)
	defer p.live.Add(-1)
	var losing atomic.Pointer[func()]
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = client.Close() }()
		buf := make([]byte, 64<<10)
		for {
			n, err := server.Read(buf)
			if n > 0 {
				if lost := losing.Load(); lost != nil {
					(*lost)()
					return
				}
				if _, err := client.Write(buf[:n]); err != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	buf := make([]byte, 64<<10)
	var frames executions
	for {
		n, err := client.Read(buf)
		if n > 0 {
			p.client.Add(int64(n))
			p.executed.Add(frames.count(buf[:n]))
			if lost := p.takeLostCommit(buf[:n]); lost != nil {
				losing.Store(&lost)
			}
			if _, err := server.Write(buf[:n]); err != nil {
				break
			}
		}
		if err != nil {
			break
		}
	}
	_ = server.Close()
	<-done
}

type privateProxy struct {
	server *httptest.Server
	mu     sync.Mutex
	sever  bool
	lose   func(body []byte) bool
	hold   func(ctx context.Context, body []byte)
}

func newPrivateProxy(t *testing.T, target string) *privateProxy {
	t.Helper()
	p := &privateProxy{}
	transport := &http.Transport{DisableKeepAlives: true}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		p.mu.Lock()
		sever, lose, hold := p.sever, p.lose, p.hold
		p.mu.Unlock()
		if err != nil || sever {
			panic(http.ErrAbortHandler)
		}
		if hold != nil {
			hold(r.Context(), body)
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+target+r.URL.Path, bytes.NewReader(body))
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		req.Header = r.Header.Clone()
		resp, err := transport.RoundTrip(req)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		defer func() { _ = resp.Body.Close() }()
		answer, err := io.ReadAll(resp.Body)
		if err != nil || (lose != nil && lose(body)) {
			panic(http.ErrAbortHandler)
		}
		p.mu.Lock()
		severed := p.sever
		p.mu.Unlock()
		if severed {
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(answer)
	}))
	p.server.Config.ErrorLog = nil
	t.Cleanup(p.server.Close)
	return p
}

func (p *privateProxy) set(change func(*privateProxy)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	change(p)
}

type child struct {
	mu       sync.Mutex
	stopping bool
	process  *os.Process
	exited   chan error
}

func (c *child) end(signal os.Signal) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopping = true
	if err := c.process.Signal(signal); !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	return nil
}

type serviceStack struct {
	*e2eRun
	dir, database, dataDir string
	clockURL               string
	binary                 string
	uncoordinated          bool
	supervised             bool
	stageTimeout           time.Duration
	addrs                  map[string]string
	postgres               map[string]*postgresProxy
	private                map[string]*privateProxy
	children               map[string]*child
	env                    []string
	logs                   map[string]*logtest.Buffer
	backend                *control.Client
	pool                   *pgxpool.Pool
}

var stackPorts atomic.Int64

func stackAddr(t *testing.T) string {
	t.Helper()
	for {
		port := 20000 + stackPorts.Add(1)
		if port > 32000 {
			t.Fatal("no unused port outside the ephemeral range")
		}
		addr := net.JoinHostPort("127.0.0.1", fmt.Sprint(port))
		l, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		return addr
	}
}

func newServiceStack(t *testing.T, r *e2eRun, dir, database string, clock window.Clock) *serviceStack {
	t.Helper()
	var out bytes.Buffer
	if err := run(t.Context(), []string{"migrate", "up", "--database-url", database}, &out, &out); err != nil {
		t.Fatalf("migrating the stack's database: %v\n%s", err, out.String())
	}
	return newUnmigratedStack(t, r, dir, database, clock)
}

func newUnmigratedStack(t *testing.T, r *e2eRun, dir, database string, clock window.Clock) *serviceStack {
	t.Helper()
	r.hooks, r.apiAddr = stackAddr(t), stackAddr(t)
	s := &serviceStack{e2eRun: r, dir: dir, database: database, dataDir: t.TempDir(), clockURL: serveClock(t, clock),
		stageTimeout: time.Hour, addrs: map[string]string{"connectors": r.hooks, "api": r.apiAddr, "distiller": stackAddr(t), "assert-worker": stackAddr(t)},
		postgres: map[string]*postgresProxy{}, private: map[string]*privateProxy{}, children: map[string]*child{}, logs: map[string]*logtest.Buffer{}}
	r.controlAddr = stackAddr(t)
	pool, err := db.Open(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s.pool = pool
	target := pool.Config().ConnConfig
	for _, name := range fourServices {
		s.postgres[name] = newPostgresProxy(t, net.JoinHostPort(target.Host, fmt.Sprint(target.Port)))
		if name != "connectors" {
			s.private[name] = newPrivateProxy(t, r.controlAddr)
		}
		s.logs[name] = r.stderr
	}
	s.backend = s.client(dir)
	return s
}

func (s *serviceStack) client(dir string) *control.Client {
	s.t.Helper()
	repo, err := config.Load(dir)
	if err != nil {
		s.t.Fatal(err)
	}
	client, err := control.NewClient("http://"+s.controlAddr, e2eControlToken, control.Identity{Deployment: "e2e", ConfigDigest: repo.Digest})
	if err != nil {
		s.t.Fatal(err)
	}
	return client
}

func (s *serviceStack) databaseFor(name string) string {
	s.t.Helper()
	u, err := url.Parse(s.database)
	if err != nil {
		s.t.Fatal(err)
	}
	u.Host = s.postgres[name].listener.Addr().String()
	q := u.Query()
	q.Set("sslmode", "disable")
	u.RawQuery = q.Encode()
	return u.String()
}

func (s *serviceStack) start(names ...string) {
	s.t.Helper()
	for _, name := range names {
		s.children[name] = s.launch(name, s.supervised)
		s.t.Cleanup(func() { s.kill(name) })
		s.ready(name, "/healthz")
	}
}

func (s *serviceStack) launch(name string, supervised bool) *child {
	s.t.Helper()
	args := []string{"--config", s.dir, "--listen", s.addrs[name], "--log-format", "json"}
	if s.uncoordinated {
		args = append(args, "--log-level", "warn")
	} else if args = append(args, "--deployment", "e2e"); name == "connectors" {
		args = append(args, "--data-dir", s.dataDir, "--data-retained", "--control-listen", s.controlAddr, "--inbox-outcome-retention", "87600h")
	} else {
		args = append(args, "--control-url", s.controlURL(name))
	}
	raw, err := json.Marshal(args)
	if err != nil {
		s.t.Fatal(err)
	}
	environment := append(s.environ(), serviceEnv+"="+name, "HEARSAY_E2E_ARGS="+string(raw), "HEARSAY_DATABASE_URL="+s.databaseFor(name),
		"HEARSAY_E2E_CLOCK="+s.clockURL, "HEARSAY_E2E_STAGE_TIMEOUT="+s.stageTimeout.String())
	begin := func() (*exec.Cmd, error) {
		command := exec.Command(os.Args[0])
		if s.binary != "" {
			command = exec.Command(s.binary, append([]string{name}, args...)...)
		}
		command.Env, command.Stdout, command.Stderr = environment, io.Discard, s.logs[name]
		return command, command.Start()
	}
	command, err := begin()
	if err != nil {
		s.t.Fatal(err)
	}
	c := &child{process: command.Process, exited: make(chan error, 1)}
	go func() {
		for {
			err := command.Wait()
			if !supervised {
				c.exited <- err
				return
			}
			time.Sleep(restartDelay)
			c.mu.Lock()
			if c.stopping {
				c.mu.Unlock()
				c.exited <- err
				return
			}
			next, startErr := begin()
			if startErr == nil {
				command, c.process = next, next.Process
			}
			c.mu.Unlock()
			if startErr != nil {
				c.exited <- startErr
				return
			}
		}
	}()
	return c
}

func (s *serviceStack) controlURL(name string) string {
	if s.binary != "" {
		return "http://" + s.controlAddr
	}
	return s.private[name].server.URL
}

func (s *serviceStack) environ() []string {
	return append(append(os.Environ(), s.env...), "HEARSAY_CONTROL_TOKEN="+e2eControlToken)
}

func (s *serviceStack) commandOutput(name string, args ...string) (stdout, stderr string, err error) {
	s.t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		s.t.Fatal(err)
	}
	command := exec.CommandContext(s.t.Context(), os.Args[0])
	command.Env = append(s.environ(), serviceEnv+"="+name, "HEARSAY_E2E_ARGS="+string(raw))
	var out, errs bytes.Buffer
	command.Stdout, command.Stderr = &out, &errs
	err = command.Run()
	return out.String(), errs.String(), err
}

func (s *serviceStack) ready(name, probe string) {
	s.t.Helper()
	waitUntil(s.t, name+" answering 200 on "+probe, time.Minute, s.logs[name], func() string {
		code, body, err := s.probe(name, probe)
		if err != nil {
			return err.Error()
		}
		if code != http.StatusOK {
			return fmt.Sprintf("%d %s", code, body)
		}
		return ""
	})
}

func (s *serviceStack) probe(name, path string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(s.t.Context(), http.MethodGet, "http://"+s.addrs[name]+path, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

func (s *serviceStack) kill(names ...string) {
	for _, name := range names {
		c := s.children[name]
		if c == nil {
			continue
		}
		delete(s.children, name)
		_ = c.end(os.Kill)
		<-c.exited
	}
}

func (s *serviceStack) stop(names ...string) {
	s.t.Helper()
	for _, name := range names {
		c := s.children[name]
		if c == nil {
			continue
		}
		delete(s.children, name)
		if err := c.end(syscall.SIGTERM); err != nil {
			s.t.Error(err)
		}
		select {
		case err := <-c.exited:
			if err != nil {
				s.t.Errorf("%s stopped with %v\n%s", name, err, s.logs[name].String())
			}
		case <-time.After(30 * time.Second):
			s.t.Errorf("%s did not stop", name)
			_ = c.end(os.Kill)
			<-c.exited
		}
	}
}

func (s *serviceStack) status() window.Status {
	s.t.Helper()
	status, err := window.ReadStatus(s.t.Context(), s.backend, time.Now())
	if err != nil {
		s.t.Fatalf("reading private window status: %v\n%s", err, s.stderr.String())
	}
	return status
}

func (s *serviceStack) admit(advance func()) {
	status, err := window.ReadStatus(s.t.Context(), s.backend, time.Now())
	if err == nil && status.State != "active" {
		advance()
	}
}

func (s *serviceStack) publish(advance func(), after uint64, within time.Duration) window.Status {
	s.t.Helper()
	var status window.Status
	waitUntil(s.t, fmt.Sprintf("a completed generation after %d", after), within, s.stderr, func() string {
		var err error
		if status, err = window.ReadStatus(s.t.Context(), s.backend, time.Now()); err != nil {
			return err.Error()
		}
		if status.State == "complete" && status.Generation > after {
			return ""
		}
		if status.State != "active" {
			advance()
		}
		return fmt.Sprintf("state=%s stage=%s failure=%s generation=%d pending=%d security=%+v", status.State, status.Window.Stage, status.Failure, status.Generation, status.Backlog.Pending, status.Security)
	})
	return status
}

func (s *serviceStack) countEvents(source string) int {
	s.t.Helper()
	var n int
	if err := s.pool.QueryRow(s.t.Context(), `SELECT count(*) FROM l0_events WHERE source=$1`, source).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}
