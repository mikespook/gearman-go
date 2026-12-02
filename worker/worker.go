// The worker package helps developers to develop Gearman's worker
// in an easy way.
package worker

import (
	"fmt"
	"strconv"
	"sync"
	"time"
)

const (
	Unlimited = iota
	OneByOne
)

const (
	// DefaultGrabTimeout is the answer deadline of the outstanding grab of
	// a limited worker when Worker.GrabTimeout is zero. A job server
	// answers a grab within milliseconds; one that sends nothing for this
	// long is dead or hung, and its connection is closed.
	DefaultGrabTimeout = 15 * time.Second
	// DefaultDialTimeout bounds every connect (Ready and Reconnect) when
	// Worker.DialTimeout is zero.
	DefaultDialTimeout = 10 * time.Second
)

// Worker is the only structure needed by worker side developing.
// It can connect to multi-server and grab jobs.
type Worker struct {
	sync.Mutex
	agents  []*agent
	funcs   jobFuncs
	in      chan *inPack
	quit    chan struct{} // closed by Close: ends Work and stops the agents delivering
	running bool
	ready   bool

	Id           string
	ErrorHandler ErrorHandler
	JobHandler   JobHandler
	limit        chan bool

	// GrabTimeout: how long a limited worker waits for the answer to its
	// outstanding grab before it closes that server's connection (the
	// ErrorHandler then gets a WorkerDisconnectError, and the next server
	// is grabbed). While bytes keep arriving on that connection, as with a
	// large job on a slow link, the deadline starts again. Zero means
	// DefaultGrabTimeout. Set it before Work.
	GrabTimeout time.Duration
	// DialTimeout bounds every connect; zero means DefaultDialTimeout. Set
	// it before Ready.
	DialTimeout time.Duration

	// A limited worker has at most one job request (GRAB_JOB) outstanding
	// across all servers, and only sends one while it has a free slot; see
	// grabNext. Only the Work loop touches these.
	wake         []*agent // servers owed a grab: woken by a NOOP, or done with a job
	grabbing     *agent   // the server with the outstanding grab, nil if none
	grabEpoch    uint64   // the connection of agent grabbing the grab went out on
	grabRx       uint64   // grabbing.rx when the deadline was (re)started
	grabTimer    *time.Timer
	grabDeadline <-chan time.Time // fires when the outstanding grab is overdue; nil without one
}

func (worker *Worker) grabTimeout() time.Duration {
	if worker.GrabTimeout > 0 {
		return worker.GrabTimeout
	}
	return DefaultGrabTimeout
}

func (worker *Worker) dialTimeout() time.Duration {
	if worker.DialTimeout > 0 {
		return worker.DialTimeout
	}
	return DefaultDialTimeout
}

// New returns a worker.
//
// If limit is set to Unlimited(=0), the worker will grab all jobs
// and execute them parallelly.
// If limit is greater than zero, the number of paralled executing
// jobs are limited under the number. If limit is assgined to
// OneByOne(=1), there will be only one job executed in a time.
func New(limit int) (worker *Worker) {
	worker = &Worker{
		agents: make([]*agent, 0, limit),
		funcs:  make(jobFuncs),
		in:     make(chan *inPack, queueSize),
		quit:   make(chan struct{}),
	}
	if limit != Unlimited {
		worker.limit = make(chan bool, limit-1)
	}
	return
}

// inner error handling
func (worker *Worker) err(e error) {
	if worker.ErrorHandler != nil {
		worker.ErrorHandler(e)
	}
}

// AddServer adds a Gearman job server.
//
// addr should be formated as 'host:port'.
func (worker *Worker) AddServer(net, addr string) (err error) {
	// Create a new job server's client as a agent of server
	a, err := newAgent(net, addr, worker)
	if err != nil {
		return err
	}
	worker.agents = append(worker.agents, a)
	return
}

// Broadcast an outpack to all Gearman server.
func (worker *Worker) broadcast(outpack *outPack) {
	for _, v := range worker.agents {
		v.Write(outpack)
	}
}

// AddFunc adds a function.
// Set timeout as Unlimited(=0) to disable executing timeout.
func (worker *Worker) AddFunc(funcname string,
	f JobFunc, timeout uint32) (err error) {
	worker.Lock()
	defer worker.Unlock()
	if _, ok := worker.funcs[funcname]; ok {
		return fmt.Errorf("The function already exists: %s", funcname)
	}
	worker.funcs[funcname] = &jobFunc{f: f, timeout: timeout}
	if worker.running {
		worker.addFunc(funcname, timeout)
	}
	return
}

// inner add
func (worker *Worker) addFunc(funcname string, timeout uint32) {
	outpack := prepFuncOutpack(funcname, timeout)
	worker.broadcast(outpack)
}

func prepFuncOutpack(funcname string, timeout uint32) *outPack {
	outpack := getOutPack()
	if timeout == 0 {
		outpack.dataType = dtCanDo
		outpack.data = []byte(funcname)
	} else {
		outpack.dataType = dtCanDoTimeout
		l := len(funcname)

		timeoutString := strconv.FormatUint(uint64(timeout), 10)
		outpack.data = getBuffer(l + len(timeoutString) + 1)
		copy(outpack.data, []byte(funcname))
		outpack.data[l] = '\x00'
		copy(outpack.data[l+1:], []byte(timeoutString))
	}
	return outpack
}

// RemoveFunc removes a function.
func (worker *Worker) RemoveFunc(funcname string) (err error) {
	worker.Lock()
	defer worker.Unlock()
	if _, ok := worker.funcs[funcname]; !ok {
		return fmt.Errorf("The function does not exist: %s", funcname)
	}
	delete(worker.funcs, funcname)
	if worker.running {
		worker.removeFunc(funcname)
	}
	return
}

// inner remove
func (worker *Worker) removeFunc(funcname string) {
	outpack := getOutPack()
	outpack.dataType = dtCantDo
	outpack.data = []byte(funcname)
	worker.broadcast(outpack)
}

// deliver hands an incoming packet to the Work loop; false once the worker
// is closed.
func (worker *Worker) deliver(inpack *inPack) bool {
	select {
	case worker.in <- inpack:
		return true
	case <-worker.quit:
		return false
	}
}

// inner package handling
//
// An unlimited worker grabs on every server as soon as it is woken. A
// limited worker (OneByOne or more) must not: a job assigned by a second
// server while all slots are busy would wait in the queue of this worker,
// although the server counts it as running and no idle worker can take it.
// So it remembers which servers woke it and grabs them one at a time
// (grabNext), the way libgearman does.
func (worker *Worker) handleInPack(inpack *inPack) {
	limited := worker.limit != nil
	switch inpack.dataType {
	case dtLost:
		if limited {
			worker.grabNext() // drops a grab on that connection, grabs the next server
		}
	case dtNoJob:
		if !limited {
			inpack.a.PreSleep()
			return
		}
		worker.grabAnswered(inpack)
		if inpack.a.alive(inpack.epoch) {
			inpack.a.PreSleep()
		}
		worker.grabNext()
	case dtNoop:
		if !limited {
			inpack.a.Grab()
			return
		}
		if inpack.a.alive(inpack.epoch) {
			worker.wakeUp(inpack.a)
		}
		worker.grabNext()
	case dtJobAssign, dtJobAssignUniq:
		if limited {
			worker.grabAnswered(inpack)
		}
		if !inpack.a.alive(inpack.epoch) {
			// The connection the job came on is lost: the server has
			// already given it to another worker.
			worker.err(fmt.Errorf("job %s skipped: its connection to %s was lost", inpack.handle, inpack.a.addr))
			if limited {
				worker.grabNext()
			}
			return
		}
		go func() {
			if err := worker.exec(inpack); err != nil {
				worker.err(err)
			}
		}()
		if !limited {
			inpack.a.Grab()
			return
		}
		worker.limit <- true
		worker.wakeUp(inpack.a)
		worker.grabNext()
	case dtError:
		worker.err(inpack.Err())
		if limited && worker.grabbing == inpack.a && worker.grabEpoch == inpack.epoch {
			// An error answers the outstanding grab too: go to sleep on
			// that server and grab the next one.
			worker.clearGrab()
			if inpack.a.alive(inpack.epoch) {
				inpack.a.PreSleep()
			}
			worker.grabNext()
		}
		worker.customeHandler(inpack)
	default:
		worker.customeHandler(inpack)
	}
}

// wakeUp queues a for a grab, once.
func (worker *Worker) wakeUp(a *agent) {
	for _, w := range worker.wake {
		if w == a {
			return
		}
	}
	worker.wake = append(worker.wake, a)
}

// grabAnswered clears the outstanding grab if inpack answers it.
func (worker *Worker) grabAnswered(inpack *inPack) {
	if worker.grabbing == inpack.a && worker.grabEpoch == inpack.epoch {
		worker.clearGrab()
	}
}

// setGrab records the outstanding grab and starts its answer deadline.
func (worker *Worker) setGrab(a *agent, epoch uint64) {
	worker.grabbing, worker.grabEpoch = a, epoch
	worker.armGrab()
}

// armGrab (re)starts the answer deadline of the outstanding grab.
func (worker *Worker) armGrab() {
	worker.grabRx = worker.grabbing.rx.Load()
	worker.grabTimer = time.NewTimer(worker.grabTimeout())
	worker.grabDeadline = worker.grabTimer.C
}

// clearGrab forgets the outstanding grab and its deadline.
func (worker *Worker) clearGrab() {
	worker.grabbing = nil
	if worker.grabTimer != nil {
		worker.grabTimer.Stop()
		worker.grabTimer = nil
	}
	worker.grabDeadline = nil
}

// grabExpired: the outstanding grab got no answer within GrabTimeout. If
// bytes arrived on its connection meanwhile, the answer is on its way (a
// large job on a slow link) and the deadline starts again. Otherwise the
// server is dead or hung, and waiting longer would keep the other servers
// from being grabbed. Closing the connection hands it to the lost-connection
// path: a WorkerDisconnectError for the ErrorHandler, a late answer from that
// connection is ignored, and the server requeues whatever it assigned on it.
func (worker *Worker) grabExpired() {
	a, epoch := worker.grabbing, worker.grabEpoch
	if a != nil && a.alive(epoch) && a.rx.Load() != worker.grabRx {
		worker.armGrab()
		return
	}
	worker.clearGrab()
	if a != nil && a.dropConn(epoch) {
		worker.err(fmt.Errorf("grab on %s not answered within %s: connection closed", a.addr, worker.grabTimeout()))
	}
	worker.grabNext()
}

// grabNext sends the next grab of a limited worker: only if none is
// outstanding, to the first woken server whose connection is up. A grab on
// a connection that was lost since is forgotten: its answer never comes.
// The caller guarantees a free slot (the Work loop only gets here after
// worker.limit took the running job).
func (worker *Worker) grabNext() {
	if worker.grabbing != nil {
		if worker.grabbing.alive(worker.grabEpoch) {
			return
		}
		worker.clearGrab()
	}
	for len(worker.wake) > 0 {
		a := worker.wake[0]
		worker.wake = worker.wake[1:]
		// A server that is down is woken again after its reconnect
		// (PRE_SLEEP, then a NOOP if it has work).
		if epoch, ok := a.grabNow(); ok {
			worker.setGrab(a, epoch)
			return
		}
	}
}

// Connect to Gearman server and tell every server
// what can this worker do.
func (worker *Worker) Ready() (err error) {
	if len(worker.agents) == 0 {
		return ErrNoneAgents
	}
	if len(worker.funcs) == 0 {
		return ErrNoneFuncs
	}
	for i, a := range worker.agents {
		if err = a.Connect(); err != nil {
			// Do not leave the servers connected so far behind: Close is
			// a no-op before Work.
			for _, c := range worker.agents[:i] {
				c.disconnect()
			}
			return
		}
	}
	for funcname, f := range worker.funcs {
		worker.addFunc(funcname, f.timeout)
	}
	worker.ready = true
	return
}

// Work start main loop (blocking)
// Most of time, this should be evaluated in goroutine.
func (worker *Worker) Work() {
	if !worker.ready {
		// didn't run Ready beforehand, so we'll have to do it:
		err := worker.Ready()
		if err != nil {
			panic(err)
		}
	}

	worker.Lock()
	worker.running = true
	worker.Unlock()

	if worker.limit != nil {
		worker.wake = append([]*agent(nil), worker.agents...)
		worker.grabNext()
	} else {
		for _, a := range worker.agents {
			a.Grab()
		}
	}
	for {
		select {
		case inpack := <-worker.in:
			worker.handleInPack(inpack)
		case <-worker.grabDeadline:
			worker.grabExpired()
		case <-worker.quit:
			worker.clearGrab()
			return
		}
	}
}

// custome handling warper
func (worker *Worker) customeHandler(inpack *inPack) {
	if worker.JobHandler != nil {
		if err := worker.JobHandler(inpack); err != nil {
			worker.err(err)
		}
	}
}

// Close connection and exit main loop
func (worker *Worker) Close() {
	worker.Lock()
	defer worker.Unlock()
	if worker.running == true {
		for _, a := range worker.agents {
			a.Close()
		}
		worker.running = false
		close(worker.quit)
	}
}

// Echo
func (worker *Worker) Echo(data []byte) {
	outpack := getOutPack()
	outpack.dataType = dtEchoReq
	outpack.data = data
	worker.broadcast(outpack)
}

// Reset removes all of functions.
// Both from the worker and job servers.
func (worker *Worker) Reset() {
	outpack := getOutPack()
	outpack.dataType = dtResetAbilities
	worker.broadcast(outpack)
	worker.funcs = make(jobFuncs)
}

// Set the worker's unique id.
func (worker *Worker) SetId(id string) {
	worker.Id = id
	outpack := getOutPack()
	outpack.dataType = dtSetClientId
	outpack.data = []byte(id)
	worker.broadcast(outpack)
}

// inner job executing
func (worker *Worker) exec(inpack *inPack) (err error) {
	defer func() {
		if worker.limit != nil {
			<-worker.limit
		}
		if r := recover(); r != nil {
			if e, ok := r.(error); ok {
				err = e
			} else {
				err = ErrUnknown
			}
		}
	}()
	f, ok := worker.funcs[inpack.fn]
	if !ok {
		return fmt.Errorf("The function does not exist: %s", inpack.fn)
	}
	var r *result
	if f.timeout == 0 {
		d, e := f.f(inpack)
		r = &result{data: d, err: e}
	} else {
		r = execTimeout(f.f, inpack, time.Duration(f.timeout)*time.Second)
	}
	if worker.running {
		outpack := getOutPack()
		if r.err == nil {
			outpack.dataType = dtWorkComplete
		} else {
			if len(r.data) == 0 {
				outpack.dataType = dtWorkFail
			} else {
				outpack.dataType = dtWorkException
			}
			err = r.err
		}
		outpack.handle = inpack.handle
		outpack.data = r.data
		// Only on the connection the job came on: after a reconnect the
		// server has already given the job to another worker.
		if sent, werr := inpack.a.writeIfAlive(inpack.epoch, outpack); !sent {
			worker.err(fmt.Errorf("result of job %s dropped: its connection to %s was lost", inpack.handle, inpack.a.addr))
		} else if werr != nil {
			worker.err(fmt.Errorf("result of job %s not sent to %s: %w", inpack.handle, inpack.a.addr, werr))
		}
	}
	return
}

// funcOutpacks returns the CAN_DO packets of all functions, for a reconnect.
func (worker *Worker) funcOutpacks() []*outPack {
	worker.Lock()
	defer worker.Unlock()
	outpacks := make([]*outPack, 0, len(worker.funcs))
	for funcname, f := range worker.funcs {
		outpacks = append(outpacks, prepFuncOutpack(funcname, f.timeout))
	}
	return outpacks
}

// inner result
type result struct {
	data []byte
	err  error
}

// executing timer
func execTimeout(f JobFunc, job Job, timeout time.Duration) (r *result) {
	rslt := make(chan *result)
	defer close(rslt)
	go func() {
		defer func() { recover() }()
		d, e := f(job)
		rslt <- &result{data: d, err: e}
	}()
	select {
	case r = <-rslt:
	case <-time.After(timeout):
		return &result{err: ErrTimeOut}
	}
	return r
}

// Error type passed when a worker connection disconnects
type WorkerDisconnectError struct {
	err   error
	agent *agent
}

func (e *WorkerDisconnectError) Error() string {
	return e.err.Error()
}

// Responds to the error by asking the worker to reconnect
func (e *WorkerDisconnectError) Reconnect() (err error) {
	return e.agent.reconnect()
}

// Which server was this for?
func (e *WorkerDisconnectError) Server() (net string, addr string) {
	return e.agent.net, e.agent.addr
}
