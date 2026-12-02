package worker

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

// The agent of job server.
type agent struct {
	sync.Mutex
	conn      net.Conn
	rw        *bufio.ReadWriter
	worker    *Worker
	in        chan []byte
	net, addr string

	// epoch numbers the connections of this agent: Connect and every
	// successful reconnect increment it. Every packet carries the epoch of
	// the connection it arrived on, so a packet from a lost connection can
	// be recognised (see alive).
	epoch atomic.Uint64
	// down is set when the connection of the current epoch is lost or
	// closed, and cleared by a (re)connect.
	down atomic.Bool
	// closed is set by Close: a reconnect after that is refused. Guarded by
	// the agent's Mutex.
	closed bool
	// rx counts the bytes read from the server, over all connections: the
	// grab deadline starts again while an answer is still arriving.
	rx atomic.Uint64
	// dial opens a connection; net.Dial, replaceable in tests.
	dial func(network, address string) (net.Conn, error)
}

// Create the agent of job server.
func newAgent(net, addr string, worker *Worker) (a *agent, err error) {
	a = &agent{
		net:    net,
		addr:   addr,
		worker: worker,
		in:     make(chan []byte, queueSize),
	}
	return
}

// dialTimeout is net.DialTimeout; replaceable in tests.
var dialTimeout = net.DialTimeout

func (a *agent) dialer() func(network, address string) (net.Conn, error) {
	if a.dial != nil {
		return a.dial
	}
	timeout := a.worker.dialTimeout()
	return func(network, address string) (net.Conn, error) {
		return dialTimeout(network, address, timeout)
	}
}

func (a *agent) Connect() (err error) {
	a.Lock()
	defer a.Unlock()
	a.conn, err = a.dialer()(a.net, a.addr)
	if err != nil {
		return
	}
	a.rw = a.newRW(a.conn)
	a.down.Store(false)
	go a.work(a.epoch.Add(1), a.rw)
	return
}

// newRW buffers conn; what is read from it counts in rx.
func (a *agent) newRW(conn net.Conn) *bufio.ReadWriter {
	return bufio.NewReadWriter(bufio.NewReader(rxCounter{conn, &a.rx}),
		bufio.NewWriter(conn))
}

type rxCounter struct {
	r io.Reader
	n *atomic.Uint64
}

func (c rxCounter) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(uint64(n))
	return n, err
}

// alive reports whether epoch is the agent's current connection and that
// connection is not lost.
func (a *agent) alive(epoch uint64) bool {
	return !a.down.Load() && a.epoch.Load() == epoch
}

// work reads the connection of epoch through rw, its own reader: never the
// agent's current rw, which a later reconnect replaces. So two reconnects
// for one disconnect can never leave two readers on one connection.
func (a *agent) work(epoch uint64, rw *bufio.ReadWriter) {
	defer func() {
		if err := recover(); err != nil {
			a.worker.err(err.(error))
		}
	}()

	var inpack *inPack
	var l int
	var err error
	var data, leftdata []byte
	for {
		if data, err = read(rw); err != nil {
			if opErr, ok := err.(*net.OpError); ok && opErr.Temporary() {
				continue
			}
			// The connection is gone (EOF, reset, or closed by Close).
			// Recovery is up to the ErrorHandler (WorkerDisconnectError).
			a.disconnect_error(epoch, err)
			break
		}
		if len(leftdata) > 0 { // some data left for processing
			data = append(leftdata, data...)
		}
		if len(data) < minPacketLength { // not enough data
			leftdata = data
			continue
		}
		for {
			if inpack, l, err = decodeInPack(data); err != nil {
				a.worker.err(err)
				leftdata = data
				break
			} else {
				leftdata = nil
				inpack.a = a
				inpack.epoch = epoch
				if !a.worker.deliver(inpack) {
					return
				}
				if len(data) == l {
					break
				}
				if len(data) > l {
					data = data[l:]
				}
			}
		}
	}
}

// disconnect_error marks the connection of epoch as lost and reports a
// WorkerDisconnectError, unless the agent was closed or has reconnected
// since. The ErrorHandler runs without the agent's lock, so it may call
// Reconnect directly.
func (a *agent) disconnect_error(epoch uint64, err error) {
	a.Lock()
	report := a.conn != nil && a.epoch.Load() == epoch
	if report {
		a.down.Store(true)
	}
	a.Unlock()

	if report {
		// Tell the Work loop first: a grab outstanding on this connection
		// will never be answered, also not while the ErrorHandler is busy
		// reconnecting.
		a.worker.deliver(&inPack{dataType: dtLost, a: a, epoch: epoch})
		a.worker.err(&WorkerDisconnectError{
			err:   err,
			agent: a,
		})
	}
}

// Close closes the connection for good: a later reconnect is refused.
func (a *agent) Close() {
	a.Lock()
	defer a.Unlock()
	a.closed = true
	a.disconnectLocked()
}

// disconnect closes the connection but allows a later Connect (Ready
// cleans up with it after a failed connect).
func (a *agent) disconnect() {
	a.Lock()
	defer a.Unlock()
	a.disconnectLocked()
}

func (a *agent) disconnectLocked() {
	a.down.Store(true)
	if a.conn != nil {
		a.conn.Close()
		a.conn = nil
	}
}

func (a *agent) Grab() {
	a.Lock()
	defer a.Unlock()
	a.grab()
}

func (a *agent) grab() error {
	outpack := getOutPack()
	outpack.dataType = dtGrabJobUniq
	return a.write(outpack)
}

// grabNow sends GRAB_JOB_UNIQ on the current connection and returns that
// connection's epoch; false if the connection is lost or the write fails.
func (a *agent) grabNow() (uint64, bool) {
	a.Lock()
	defer a.Unlock()
	if a.conn == nil || a.down.Load() {
		return 0, false
	}
	if err := a.grab(); err != nil {
		return 0, false
	}
	return a.epoch.Load(), true
}

func (a *agent) PreSleep() {
	a.Lock()
	defer a.Unlock()
	a.preSleep()
}

func (a *agent) preSleep() error {
	outpack := getOutPack()
	outpack.dataType = dtPreSleep
	return a.write(outpack)
}

// reconnect dials the server again and registers the functions. The dial
// runs without the agent's lock: a dial that hangs (a server that vanished
// without a reset) blocks neither Close nor the Work loop. After Close the
// new connection is closed again and ErrClosed returned.
//
// A limited worker (OneByOne or more) then sends PRE_SLEEP instead of a
// grab: the server wakes it with a NOOP when there is work, and the Work
// loop decides when to grab (see Worker.grabNext).
func (a *agent) reconnect() error {
	conn, err := a.dialer()(a.net, a.addr)
	if err != nil {
		return err
	}
	funcs := a.worker.funcOutpacks()

	a.Lock()
	defer a.Unlock()
	if a.closed {
		conn.Close()
		return ErrClosed
	}
	if a.conn != nil {
		a.conn.Close() // the lost connection
	}
	a.conn = conn
	rw := a.newRW(a.conn)
	a.rw = rw
	epoch := a.epoch.Add(1)
	a.down.Store(false)

	for _, outpack := range funcs {
		a.write(outpack)
	}
	if a.worker.limit != nil {
		a.preSleep()
	} else {
		a.grab()
	}

	go a.work(epoch, rw)
	return nil
}

// dropConn closes the connection of epoch without closing the agent: the
// read loop then reports the loss (WorkerDisconnectError, and the Work loop
// moves on), and a reconnect stays possible. False if that connection is
// already gone or replaced.
func (a *agent) dropConn(epoch uint64) bool {
	a.Lock()
	defer a.Unlock()
	if a.conn == nil || a.epoch.Load() != epoch || a.down.Load() {
		return false
	}
	a.down.Store(true)
	a.conn.Close()
	return true
}

// read length bytes from the socket
func read(rw *bufio.ReadWriter) (data []byte, err error) {
	n := 0

	tmp := getBuffer(bufferSize)
	var buf bytes.Buffer

	// read the header so we can get the length of the data
	if n, err = rw.Read(tmp); err != nil {
		return
	}
	dl := int(binary.BigEndian.Uint32(tmp[8:12]))

	// write what we read so far
	buf.Write(tmp[:n])

	// read until we receive all the data
	for buf.Len() < dl+minPacketLength {
		if n, err = rw.Read(tmp); err != nil {
			return buf.Bytes(), err
		}

		buf.Write(tmp[:n])
	}

	return buf.Bytes(), err
}

// Internal write the encoded job.
func (a *agent) write(outpack *outPack) (err error) {
	var n int
	buf := outpack.Encode()
	for i := 0; i < len(buf); i += n {
		n, err = a.rw.Write(buf[i:])
		if err != nil {
			return err
		}
	}
	return a.rw.Flush()
}

// Write with lock
func (a *agent) Write(outpack *outPack) (err error) {
	a.Lock()
	defer a.Unlock()
	return a.write(outpack)
}

// writeIfAlive writes outpack only on the connection of epoch; false if
// that connection is lost (the server already requeued the job).
func (a *agent) writeIfAlive(epoch uint64, outpack *outPack) (bool, error) {
	a.Lock()
	defer a.Unlock()
	if a.conn == nil || !a.alive(epoch) {
		return false, nil
	}
	return true, a.write(outpack)
}
