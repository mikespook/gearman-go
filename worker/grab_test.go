package worker

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeServer speaks enough of the worker protocol to test the grab
// scheduling: CAN_DO, GRAB_JOB(_UNIQ) answered from a queue, PRE_SLEEP and
// NOOP, WORK_* results, and like gearmand it requeues the jobs of a
// connection that is lost.
type fakeServer struct {
	t        *testing.T
	ln       net.Listener
	addr     string
	spans    *spans
	mu       sync.Mutex
	conns    map[net.Conn]bool // value: sleeping
	assigned map[net.Conn][]fakeJob
	queue    []fakeJob
	packets  []uint32 // every packet type received, in order
	results  chan fakeResult
	silent   atomic.Bool // take grabs without answering them
	errOnce  atomic.Bool // answer the next grab with ERROR
}

type fakeJob struct{ handle, fn, data string }

// spans records, over all servers, when each job was assigned and when its
// result arrived.
type spans struct {
	mu    sync.Mutex
	start map[string]time.Time
	end   map[string]time.Time
}

func newSpans() *spans {
	return &spans{start: map[string]time.Time{}, end: map[string]time.Time{}}
}

func (s *spans) assigned(handle string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.start[handle] = time.Now()
}

func (s *spans) finished(handle string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.end[handle] = time.Now()
}

// maxOverlap is the longest time two jobs were assigned at once. A job held
// behind a running one overlaps it for the whole job; between two jobs that
// follow each other only the delivery of a packet overlaps.
func (s *spans) maxOverlap() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	var longest time.Duration
	for h1, s1 := range s.start {
		for h2, s2 := range s.start {
			if h1 >= h2 {
				continue
			}
			from, to := s1, s.end[h1]
			if s2.After(from) {
				from = s2
			}
			if e2 := s.end[h2]; e2.Before(to) {
				to = e2
			}
			if d := to.Sub(from); d > longest {
				longest = d
			}
		}
	}
	return longest
}

type fakeResult struct {
	handle, data string
	typ          uint32
}

func newFakeServer(t *testing.T, sp *spans) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeServer{t: t, ln: ln, addr: ln.Addr().String(), spans: sp,
		conns: map[net.Conn]bool{}, assigned: map[net.Conn][]fakeJob{}, results: make(chan fakeResult, 16)}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[c] = false
			s.mu.Unlock()
			go s.serve(c)
		}
	}()
	t.Cleanup(func() { ln.Close(); s.drop() })
	return s
}

func resPacket(typ uint32, data []byte) []byte {
	buf := make([]byte, 12+len(data))
	copy(buf, "\x00RES")
	binary.BigEndian.PutUint32(buf[4:8], typ)
	binary.BigEndian.PutUint32(buf[8:12], uint32(len(data)))
	copy(buf[12:], data)
	return buf
}

func (s *fakeServer) serve(c net.Conn) {
	defer s.lost(c)
	head := make([]byte, 12)
	for {
		if _, err := io.ReadFull(c, head); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(head[8:12]))
		if _, err := io.ReadFull(c, body); err != nil {
			return
		}
		typ := binary.BigEndian.Uint32(head[4:8])
		s.mu.Lock()
		s.packets = append(s.packets, typ)
		switch typ {
		case dtPreSleep:
			s.conns[c] = true
			if len(s.queue) > 0 {
				c.Write(resPacket(dtNoop, nil))
			}
		case dtGrabJob, dtGrabJobUniq:
			s.conns[c] = false
			if s.silent.Load() {
				break
			}
			if s.errOnce.CompareAndSwap(true, false) {
				c.Write(resPacket(dtError, []byte("ERR_TEST\x00grab refused")))
				break
			}
			if len(s.queue) == 0 {
				c.Write(resPacket(dtNoJob, nil))
				break
			}
			j := s.queue[0]
			s.queue = s.queue[1:]
			s.assigned[c] = append(s.assigned[c], j)
			s.spans.assigned(j.handle)
			c.Write(resPacket(dtJobAssignUniq, []byte(j.handle+"\x00"+j.fn+"\x00\x00"+j.data)))
		case dtWorkComplete, dtWorkFail, dtWorkException:
			handle, data, _ := bytes.Cut(body, []byte{0})
			for i, j := range s.assigned[c] {
				if j.handle == string(handle) {
					s.assigned[c] = append(s.assigned[c][:i], s.assigned[c][i+1:]...)
					s.spans.finished(j.handle)
					break
				}
			}
			s.results <- fakeResult{handle: string(handle), data: string(data), typ: typ}
		}
		s.mu.Unlock()
	}
}

// lost requeues the unfinished jobs of c, like gearmand does.
func (s *fakeServer) lost(c net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.assigned[c] {
		s.queue = append([]fakeJob{j}, s.queue...)
	}
	delete(s.assigned, c)
	delete(s.conns, c)
	s.wakeLocked()
}

func (s *fakeServer) wakeLocked() {
	if len(s.queue) == 0 {
		return
	}
	for c, sleeping := range s.conns {
		if sleeping {
			c.Write(resPacket(dtNoop, nil))
		}
	}
}

func (s *fakeServer) add(j fakeJob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queue = append(s.queue, j)
	s.wakeLocked()
}

// drop closes every connection (a server restart; the listener stays).
func (s *fakeServer) drop() {
	s.mu.Lock()
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
}

func (s *fakeServer) received() []uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint32(nil), s.packets...)
}

func (s *fakeServer) result(t *testing.T) fakeResult {
	t.Helper()
	select {
	case r := <-s.results:
		return r
	case <-time.After(3 * time.Second):
		t.Fatalf("no result at %s", s.addr)
		return fakeResult{}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// startWorker runs a OneByOne worker for "fn" on servers.
func startWorker(t *testing.T, f JobFunc, errs chan<- error, servers ...*fakeServer) *Worker {
	t.Helper()
	return startWorkerWith(t, nil, f, errs, servers...)
}

// startWorkerWith is startWorker with opt applied before Ready (it may
// replace the ErrorHandler).
func startWorkerWith(t *testing.T, opt func(*Worker), f JobFunc, errs chan<- error, servers ...*fakeServer) *Worker {
	t.Helper()
	w := New(OneByOne)
	w.ErrorHandler = func(e error) {
		select {
		case errs <- e:
		default:
		}
	}
	if opt != nil {
		opt(w)
	}
	for _, s := range servers {
		if err := w.AddServer("tcp", s.addr); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.AddFunc("fn", f, 0); err != nil {
		t.Fatal(err)
	}
	if err := w.Ready(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); w.Work() }()
	t.Cleanup(func() {
		w.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("Work did not return after Close")
		}
	})
	return w
}

// A OneByOne worker on two servers that both have work never holds a
// second job: only one job is assigned to it at any time, and all run.
func TestOneByOneHoldsNoSecondJob(t *testing.T) {
	sp := newSpans()
	a, b := newFakeServer(t, sp), newFakeServer(t, sp)
	for i, s := range []*fakeServer{a, b, a, b} {
		s.add(fakeJob{handle: "H:" + string(rune('0'+i)), fn: "fn", data: "x"})
	}
	var running, maxRunning atomic.Int32
	f := func(job Job) ([]byte, error) {
		if n := running.Add(1); n > maxRunning.Load() {
			maxRunning.Store(n)
		}
		time.Sleep(100 * time.Millisecond)
		running.Add(-1)
		return []byte("ok"), nil
	}
	startWorker(t, f, nil, a, b)

	for range 2 {
		a.result(t)
		b.result(t)
	}
	if d := sp.maxOverlap(); d > 50*time.Millisecond {
		t.Errorf("two jobs assigned at the same time for %s: one was held behind the other", d)
	}
	if m := maxRunning.Load(); m != 1 {
		t.Errorf("jobs running at the same time = %d, want 1", m)
	}
}

// A job on B stays at B (where another worker can take it) for as long as
// the worker is busy, also when A gives it its next job: the old scheduling
// grabbed A and B at once after a job and held B's job behind A's.
func TestOneByOneLeavesOtherServerAloneWhileBusy(t *testing.T) {
	sp := newSpans()
	a, b := newFakeServer(t, sp), newFakeServer(t, sp)
	release := map[string]chan struct{}{"H:a1": make(chan struct{}), "H:a2": make(chan struct{})}
	started := make(chan string, 4)
	f := func(job Job) ([]byte, error) {
		started <- job.Handle()
		if ch := release[job.Handle()]; ch != nil {
			<-ch
		}
		return []byte("ok"), nil
	}
	startWorker(t, f, nil, a, b)
	eventually(t, "worker asleep on both servers", func() bool {
		return sleepingConns(a) == 1 && sleepingConns(b) == 1
	})
	bQueued := func() int {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.queue)
	}

	a.add(fakeJob{handle: "H:a1", fn: "fn"})
	if h := <-started; h != "H:a1" {
		t.Fatalf("started %s", h)
	}
	a.add(fakeJob{handle: "H:a2", fn: "fn"})
	b.add(fakeJob{handle: "H:b1", fn: "fn"})
	time.Sleep(50 * time.Millisecond)
	if n := bQueued(); n != 1 {
		t.Fatalf("job on B taken during a1: queue = %d, want 1", n)
	}
	close(release["H:a1"])
	next := <-started
	time.Sleep(50 * time.Millisecond)
	if next == "H:a2" && bQueued() != 1 {
		t.Fatalf("job on B taken while a2 runs: it is held behind a2")
	}
	close(release["H:a2"])
	<-started // the third job
	results := map[string]bool{}
	for range 2 {
		results[a.result(t).handle] = true
	}
	results[b.result(t).handle] = true
	if len(results) != 3 {
		t.Errorf("results = %v", results)
	}
}

func sleepingConns(s *fakeServer) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, sleeping := range s.conns {
		if sleeping {
			n++
		}
	}
	return n
}

// A grab outstanding on a connection that is lost is never answered: the
// worker moves on to the next server instead of waiting for it.
func TestLostGrabMovesOnToTheNextServer(t *testing.T) {
	sp := newSpans()
	a, b := newFakeServer(t, sp), newFakeServer(t, sp)
	a.silent.Store(true) // A takes grabs but never answers them
	errs := make(chan error, 8)
	startWorker(t, func(Job) ([]byte, error) { return []byte("ok"), nil }, errs, a, b)
	eventually(t, "grab outstanding on A", func() bool {
		for _, p := range a.received() {
			if p == dtGrabJobUniq {
				return true
			}
		}
		return false
	})
	b.add(fakeJob{handle: "H:b", fn: "fn"}) // B is not asleep yet: it waits for its first grab
	a.drop()
	if r := b.result(t); r.handle != "H:b" {
		t.Errorf("result at B = %+v", r)
	}
}

// After a reconnect a limited worker sends PRE_SLEEP, not GRAB_JOB: the
// server wakes it when there is work, and the job runs once.
func TestReconnectSleepsInsteadOfGrabbing(t *testing.T) {
	a := newFakeServer(t, newSpans())
	errs := make(chan error, 8)
	var runs atomic.Int32
	startWorker(t, func(Job) ([]byte, error) { runs.Add(1); return []byte("ok"), nil }, errs, a)
	eventually(t, "asleep", func() bool { return sleepingConns(a) == 1 })

	before := len(a.received())
	a.drop()
	var dc *WorkerDisconnectError
	select {
	case e := <-errs:
		if !errors.As(e, &dc) {
			t.Fatalf("error = %v, want WorkerDisconnectError", e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no WorkerDisconnectError")
	}
	if err := dc.Reconnect(); err != nil {
		t.Fatalf("Reconnect: %v", err)
	}
	eventually(t, "asleep again", func() bool { return sleepingConns(a) == 1 })
	after := a.received()[before:]
	if len(after) != 2 || after[0] != dtCanDo || after[1] != dtPreSleep {
		t.Errorf("packets after reconnect = %v, want [CAN_DO PRE_SLEEP]", after)
	}

	a.add(fakeJob{handle: "H:1", fn: "fn"})
	a.result(t)
	if n := runs.Load(); n != 1 {
		t.Errorf("runs = %d, want 1", n)
	}
}

// A job that arrived on a connection that is lost since is not run: the
// server has given it to another worker.
func TestStaleAssignmentIsSkipped(t *testing.T) {
	w := New(OneByOne)
	errs := make(chan error, 2)
	w.ErrorHandler = func(e error) { errs <- e }
	var runs atomic.Int32
	w.funcs["fn"] = &jobFunc{f: func(Job) ([]byte, error) { runs.Add(1); return nil, nil }}
	a, _ := newAgent("tcp", "127.0.0.1:1", w)
	a.epoch.Store(2) // reconnected after the job arrived on epoch 1

	w.handleInPack(&inPack{dataType: dtJobAssignUniq, handle: "H:1", fn: "fn", a: a, epoch: 1})

	if n := runs.Load(); n != 0 {
		t.Errorf("stale job ran %d time(s)", n)
	}
	select {
	case e := <-errs:
		if !strings.Contains(e.Error(), "H:1 skipped") {
			t.Errorf("error = %v", e)
		}
	default:
		t.Error("no error reported for the skipped job")
	}
}

// The result of a job whose connection was lost while it ran is not sent
// on the new connection.
func TestResultOfStaleJobIsDropped(t *testing.T) {
	w := New(Unlimited) // exec alone: a limited worker waits for the Work loop's slot
	w.running = true
	errs := make(chan error, 2)
	w.ErrorHandler = func(e error) { errs <- e }
	a, _ := newAgent("tcp", "127.0.0.1:1", w)
	server, client := net.Pipe()
	defer server.Close()
	a.conn = client
	a.rw = bufio.NewReadWriter(bufio.NewReader(client), bufio.NewWriter(client))
	a.epoch.Store(1)
	w.funcs["fn"] = &jobFunc{f: func(Job) ([]byte, error) {
		a.epoch.Store(2) // reconnect while the job runs
		return []byte("ok"), nil
	}}
	written := make(chan int, 1)
	go func() {
		buf := make([]byte, 64)
		n, _ := server.Read(buf)
		written <- n
	}()

	if err := w.exec(&inPack{dataType: dtJobAssignUniq, handle: "H:1", fn: "fn", a: a, epoch: 1}); err != nil {
		t.Fatalf("exec: %v", err)
	}
	select {
	case n := <-written:
		t.Errorf("%d bytes written for a stale job", n)
	case <-time.After(100 * time.Millisecond):
	}
	if e := <-errs; !strings.Contains(e.Error(), "H:1 dropped") {
		t.Errorf("error = %v", e)
	}
}

// A reconnect dial that hangs blocks neither Close nor other agents; once
// it returns after Close, the new connection is closed again.
func TestReconnectDialDoesNotBlockClose(t *testing.T) {
	a := newFakeServer(t, newSpans())
	w := New(OneByOne)
	ag, _ := newAgent("tcp", a.addr, w)
	release := make(chan struct{})
	ag.dial = func(network, addr string) (net.Conn, error) {
		<-release
		return net.Dial(network, addr)
	}
	result := make(chan error, 1)
	go func() { result <- ag.reconnect() }()

	closed := make(chan struct{})
	go func() { ag.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close waited for the dial")
	}
	close(release)
	if err := <-result; !errors.Is(err, ErrClosed) {
		t.Errorf("reconnect after Close = %v, want ErrClosed", err)
	}
	eventually(t, "connection of the refused reconnect closed", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return len(a.conns) == 0
	})
}

// Ready that fails on the second server closes the connection to the
// first: Close cannot, it is a no-op before Work.
func TestReadyFailureClosesConnectedServers(t *testing.T) {
	a := newFakeServer(t, newSpans())
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := ln.Addr().String()
	ln.Close()

	w := New(OneByOne)
	w.AddServer("tcp", a.addr)
	w.AddServer("tcp", dead)
	w.AddFunc("fn", func(Job) ([]byte, error) { return nil, nil }, 0)
	if err := w.Ready(); err == nil {
		t.Fatal("Ready succeeded with a dead server")
	}
	eventually(t, "connection to the first server closed", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return len(a.conns) == 0
	})
}

// Close while servers keep sending: no send on a closed channel (go test
// -race), Work returns.
func TestCloseWhileServersSend(t *testing.T) {
	a := newFakeServer(t, newSpans())
	var mu sync.Mutex
	var errs []error
	w := New(OneByOne)
	w.ErrorHandler = func(e error) {
		mu.Lock()
		defer mu.Unlock()
		errs = append(errs, e)
	}
	w.AddServer("tcp", a.addr)
	w.AddFunc("fn", func(Job) ([]byte, error) { return nil, nil }, 0)
	if err := w.Ready(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); w.Work() }()
	eventually(t, "connected", func() bool { return sleepingConns(a) == 1 })
	a.mu.Lock()
	var c net.Conn
	for conn := range a.conns {
		c = conn
	}
	a.mu.Unlock()
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				c.Write(resPacket(dtEchoRes, []byte("x")))
			}
		}
	}()
	time.Sleep(20 * time.Millisecond)
	w.Close()
	close(stop)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Work did not return")
	}
	time.Sleep(20 * time.Millisecond) // the agent's read loop ends after Work
	mu.Lock()
	defer mu.Unlock()
	for _, e := range errs {
		if strings.Contains(e.Error(), "closed channel") {
			t.Errorf("error = %v", e)
		}
	}
}

// A server that takes a grab and never answers or closes (a crashed host
// without a reset, a hung server) must not keep the worker from the other
// servers: after GrabTimeout its connection is closed, the ErrorHandler gets
// a WorkerDisconnectError, and the job on B is taken.
func TestSilentGrabDoesNotBlockOtherServer(t *testing.T) {
	sp := newSpans()
	a, b := newFakeServer(t, sp), newFakeServer(t, sp)
	var mu sync.Mutex
	var errs []error
	errCh := make(chan error, 16)
	go func() {
		for e := range errCh {
			mu.Lock()
			errs = append(errs, e)
			mu.Unlock()
		}
	}()
	startWorkerWith(t, func(w *Worker) { w.GrabTimeout = 200 * time.Millisecond },
		func(Job) ([]byte, error) { return []byte("ok"), nil }, errCh, a, b)
	eventually(t, "asleep on both", func() bool { return sleepingConns(a) == 1 && sleepingConns(b) == 1 })

	a.silent.Store(true)
	a.add(fakeJob{handle: "H:a1", fn: "fn"}) // NOOP, then a grab on A that is never answered
	time.Sleep(50 * time.Millisecond)
	b.add(fakeJob{handle: "H:b1", fn: "fn"})
	start := time.Now()
	if r := b.result(t); r.handle != "H:b1" {
		t.Fatalf("result at B = %+v", r)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("job on B took %s, want about the grab timeout (200 ms)", d)
	}
	eventually(t, "WorkerDisconnectError for A", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, e := range errs {
			var dc *WorkerDisconnectError
			if errors.As(e, &dc) {
				_, addr := dc.Server()
				return addr == a.addr
			}
		}
		return false
	})
	mu.Lock()
	defer mu.Unlock()
	found := false
	for _, e := range errs {
		found = found || strings.Contains(e.Error(), "not answered within 200ms")
	}
	if !found {
		t.Errorf("errors = %v, want the grab timeout reported", errs)
	}
}

// An unlimited worker has no grab deadline: it grabs every server at once,
// as before.
func TestUnlimitedWorkerHasNoGrabDeadline(t *testing.T) {
	w := New(Unlimited)
	w.GrabTimeout = time.Millisecond
	a, _ := newAgent("tcp", "127.0.0.1:1", w)
	server, client := net.Pipe()
	defer server.Close()
	go io.Copy(io.Discard, server)
	a.conn, a.rw = client, bufio.NewReadWriter(bufio.NewReader(client), bufio.NewWriter(client))
	a.epoch.Store(1)
	w.handleInPack(&inPack{dataType: dtNoop, a: a, epoch: 1})
	if w.grabDeadline != nil || w.grabbing != nil {
		t.Error("unlimited worker armed a grab deadline")
	}
}

// An ERROR in reply to the outstanding grab clears it: the worker sleeps on
// that server and keeps grabbing, so the job still runs.
func TestErrorAnswerClearsGrab(t *testing.T) {
	sp := newSpans()
	a := newFakeServer(t, sp)
	errCh := make(chan error, 16)
	startWorker(t, func(Job) ([]byte, error) { return []byte("ok"), nil }, errCh, a)
	eventually(t, "asleep", func() bool { return sleepingConns(a) == 1 })

	a.errOnce.Store(true)
	a.add(fakeJob{handle: "H:1", fn: "fn"})
	if r := a.result(t); r.handle != "H:1" {
		t.Errorf("result = %+v", r)
	}
	select {
	case e := <-errCh:
		if !strings.Contains(e.Error(), "ERR_TEST") {
			t.Errorf("error = %v", e)
		}
	default:
		t.Error("the ERROR answer was not reported")
	}
}

// Connect and Reconnect dial with the worker's DialTimeout (default
// DefaultDialTimeout).
func TestDialUsesTimeout(t *testing.T) {
	var got []time.Duration
	orig := dialTimeout
	dialTimeout = func(network, address string, timeout time.Duration) (net.Conn, error) {
		got = append(got, timeout)
		return nil, errors.New("no dial in this test")
	}
	defer func() { dialTimeout = orig }()

	w := New(OneByOne)
	a, _ := newAgent("tcp", "127.0.0.1:1", w)
	a.Connect()
	w.DialTimeout = 2 * time.Second
	a.reconnect()
	if len(got) != 2 || got[0] != DefaultDialTimeout || got[1] != 2*time.Second {
		t.Errorf("dial timeouts = %v, want [%s 2s]", got, DefaultDialTimeout)
	}
}

// The read loop of a connection reads only that connection: after the agent
// moved on to a new one (a second reconnect for the same disconnect), data
// on the new connection is never read by the old loop with the old epoch.
func TestReadLoopIsBoundToItsConnection(t *testing.T) {
	w := New(OneByOne)
	a, _ := newAgent("tcp", "127.0.0.1:1", w)
	oldServer, oldClient := net.Pipe()
	newServer, newClient := net.Pipe()
	defer oldServer.Close()
	defer newServer.Close()
	defer newClient.Close()
	oldRW := bufio.NewReadWriter(bufio.NewReader(oldClient), bufio.NewWriter(oldClient))
	a.conn, a.rw = oldClient, oldRW
	a.epoch.Store(1)
	done := make(chan struct{})
	go func() { defer close(done); a.work(1, oldRW) }()

	// The agent moves to a new connection; the old loop keeps reading its own.
	a.Lock()
	a.conn = newClient
	a.rw = bufio.NewReadWriter(bufio.NewReader(newClient), bufio.NewWriter(newClient))
	a.epoch.Store(2)
	a.Unlock()
	written := make(chan error, 1)
	go func() {
		_, err := newServer.Write(resPacket(dtNoop, nil))
		written <- err
	}()
	select {
	case p := <-w.in:
		t.Fatalf("old read loop delivered %+v from the new connection", p)
	case <-time.After(100 * time.Millisecond):
	}
	oldClient.Close()
	<-done
	select {
	case err := <-written:
		t.Fatalf("someone read the new connection (write returned %v)", err)
	default:
	}
}

// SendData, SendWarning and UpdateStatus of a job whose connection was lost
// send nothing on the new connection (the server would answer ERROR, which a
// limited worker could take for the answer to its grab); on the job's own
// connection they are sent.
func TestJobUpdatesOfStaleJobAreNotSent(t *testing.T) {
	w := New(OneByOne)
	a, _ := newAgent("tcp", "127.0.0.1:1", w)
	server, client := net.Pipe()
	defer server.Close()
	a.conn = client
	a.rw = bufio.NewReadWriter(bufio.NewReader(client), bufio.NewWriter(client))
	a.epoch.Store(1)
	written := make(chan []byte, 4)
	go func() {
		for {
			buf := make([]byte, 64)
			n, err := server.Read(buf)
			if err != nil {
				return
			}
			written <- buf[:n]
		}
	}()

	job := &inPack{dataType: dtJobAssignUniq, handle: "H:1", fn: "fn", a: a, epoch: 1}
	job.UpdateStatus(1, 2)
	select {
	case p := <-written:
		if typ := binary.BigEndian.Uint32(p[4:8]); typ != dtWorkStatus {
			t.Errorf("packet type %d, want WORK_STATUS", typ)
		}
	case <-time.After(time.Second):
		t.Fatal("WORK_STATUS of a live job not sent")
	}

	a.epoch.Store(2) // reconnected while the job runs
	job.SendData([]byte("d"))
	job.SendWarning([]byte("w"))
	job.UpdateStatus(2, 2)
	select {
	case p := <-written:
		t.Errorf("%d bytes written for a stale job", len(p))
	case <-time.After(100 * time.Millisecond):
	}
}

// A job whose JOB_ASSIGN takes longer than GrabTimeout to arrive (a large
// payload on a slow link) is not a silent server: while bytes keep coming
// the deadline starts again, and the job runs.
func TestSlowJobAssignIsNotAGrabTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	payload := strings.Repeat("x", 2000)
	results := make(chan string, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		head := make([]byte, 12)
		assigned := false
		for {
			if _, err := io.ReadFull(c, head); err != nil {
				return
			}
			body := make([]byte, binary.BigEndian.Uint32(head[8:12]))
			if _, err := io.ReadFull(c, body); err != nil {
				return
			}
			switch binary.BigEndian.Uint32(head[4:8]) {
			case dtGrabJob, dtGrabJobUniq:
				if assigned {
					c.Write(resPacket(dtNoJob, nil))
					break
				}
				assigned = true
				// The header with the first piece, then 40 pieces 15 ms
				// apart: about 600 ms, three times the grab timeout, with
				// gaps far below it.
				p := resPacket(dtJobAssignUniq, []byte("H:slow\x00fn\x00\x00"+payload))
				step := (len(p) - 12) / 40
				c.Write(p[:12+step])
				for i := 12 + step; i < len(p); i += step {
					time.Sleep(15 * time.Millisecond)
					end := i + step
					if end > len(p) {
						end = len(p)
					}
					c.Write(p[i:end])
				}
			case dtWorkComplete:
				handle, data, _ := bytes.Cut(body, []byte{0})
				results <- string(handle) + " " + string(data)
			}
		}
	}()
	errCh := make(chan error, 16)
	startWorkerWith(t, func(w *Worker) { w.GrabTimeout = 200 * time.Millisecond },
		func(j Job) ([]byte, error) { return []byte(strconv.Itoa(len(j.Data()))), nil },
		errCh, &fakeServer{addr: ln.Addr().String()})
	select {
	case r := <-results:
		if r != "H:slow 2000" {
			t.Errorf("result = %q", r)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("slow job did not run")
	}
	for {
		select {
		case e := <-errCh:
			t.Errorf("error: %v", e)
		default:
			return
		}
	}
}

// An ErrorHandler that reconnects synchronously, with a backoff, does not
// keep the Work loop waiting for a grab on the lost connection: the next
// server is grabbed at once, not after GrabTimeout.
func TestBlockingErrorHandlerDoesNotHoldTheGrab(t *testing.T) {
	sp := newSpans()
	a, b := newFakeServer(t, sp), newFakeServer(t, sp)
	a.silent.Store(true) // A takes grabs but never answers them
	release := make(chan struct{})
	defer close(release)
	startWorkerWith(t, func(w *Worker) {
		w.ErrorHandler = func(e error) {
			var dc *WorkerDisconnectError
			if errors.As(e, &dc) {
				<-release
			}
		}
	}, func(Job) ([]byte, error) { return []byte("ok"), nil }, nil, a, b)
	eventually(t, "grab outstanding on A", func() bool {
		for _, p := range a.received() {
			if p == dtGrabJobUniq {
				return true
			}
		}
		return false
	})
	b.add(fakeJob{handle: "H:b", fn: "fn"})
	a.drop()
	if r := b.result(t); r.handle != "H:b" {
		t.Errorf("result at B = %+v", r)
	}
}

// A result that cannot be written is reported to the ErrorHandler.
func TestFailedResultWriteIsReported(t *testing.T) {
	w := New(Unlimited)
	w.running = true
	errs := make(chan error, 2)
	w.ErrorHandler = func(e error) { errs <- e }
	a, _ := newAgent("tcp", "127.0.0.1:1", w)
	server, client := net.Pipe()
	server.Close() // every write fails
	a.conn = client
	a.rw = bufio.NewReadWriter(bufio.NewReader(client), bufio.NewWriter(client))
	a.epoch.Store(1)
	w.funcs["fn"] = &jobFunc{f: func(Job) ([]byte, error) { return []byte("ok"), nil }}

	if err := w.exec(&inPack{dataType: dtJobAssignUniq, handle: "H:1", fn: "fn", a: a, epoch: 1}); err != nil {
		t.Fatalf("exec: %v", err)
	}
	select {
	case e := <-errs:
		if !strings.Contains(e.Error(), "H:1 not sent") || !errors.Is(e, io.ErrClosedPipe) {
			t.Errorf("error = %v", e)
		}
	default:
		t.Error("failed write of the result not reported")
	}
}
