Gearman-Go
==========

This module is a [Gearman](http://gearman.org/) API for the [Go Programming Language](http://golang.org).
The protocols were written in pure Go. It contains two sub-packages:

The client package is used for sending jobs to the Gearman job server,
and getting responses from the server.

	"github.com/mikespook/gearman-go/client"

The worker package will help developers in developing Gearman worker
service easily.

	"github.com/mikespook/gearman-go/worker"

[![Build Status](https://travis-ci.org/mikespook/gearman-go.png?branch=master)](https://travis-ci.org/mikespook/gearman-go)
[![GoDoc](https://godoc.org/github.com/mikespook/gearman-go?status.png)](https://godoc.org/github.com/mikespook/gearman-go)

Install
=======

Install the client package:

> $ go get github.com/mikespook/gearman-go/client
	
Install the worker package:

> $ go get github.com/mikespook/gearman-go/worker

Both of them:

> $ go get github.com/mikespook/gearman-go

Usage
=====

## Worker

```go
// Limit number of concurrent jobs execution. 
// Use worker.Unlimited (0) if you want no limitation.
w := worker.New(worker.OneByOne)
w.ErrHandler = func(e error) {
	log.Println(e)
}
w.AddServer("127.0.0.1:4730")
// Use worker.Unlimited (0) if you want no timeout
w.AddFunc("ToUpper", ToUpper, worker.Unlimited)
// This will give a timeout of 5 seconds
w.AddFunc("ToUpperTimeOut5", ToUpper, 5)

if err := w.Ready(); err != nil {
	log.Fatal(err)
	return
}
go w.Work()
```

## Client

```go
// ...
c, err := client.New("tcp4", "127.0.0.1:4730")
// ... error handling
defer c.Close()
c.ErrorHandler = func(e error) {
	log.Println(e)
}
echo := []byte("Hello\x00 world")
echomsg, err := c.Echo(echo)
// ... error handling
log.Println(string(echomsg))
jobHandler := func(resp *client.Response) {
	log.Printf("%s", resp.Data)
}
handle, err := c.Do("ToUpper", echo, client.JobNormal, jobHandler)
// ...	
```

## Worker exceptions

A worker that fails *and* returns data raises a Gearman exception. The job
server only forwards those to a client that asked for them, by sending an
`OPTION_REQ exceptions` on the connection; without it gearmand rewrites the
exception into a plain `WORK_FAIL` and throws the worker's payload away.

The client requests that option by default, on the initial connection and on
every reconnect, so a worker exception arrives intact:

```go
jobHandler := func(resp *client.Response) {
	switch resp.DataType {
	case client.WorkComplete:
		data, _ := resp.Result()
		log.Printf("done: %s", data)
	case client.WorkException:
		// err is client.ErrWorkException; data is the worker's payload.
		data, err := resp.Result()
		log.Printf("exception: %s (%v)", data, err)
	case client.WorkFail:
		log.Printf("failed without a payload")
	}
}
```

`WORK_EXCEPTION` is terminal: the job is finished and no `WORK_FAIL` or
`WORK_COMPLETE` follows it.

### Upgrading

Before this option existed, a worker exception reached the client as a
`WORK_FAIL`. It now arrives as a `WORK_EXCEPTION` instead:

| | before | now |
|---|---|---|
| `resp.DataType` | `client.WorkFail` | `client.WorkException` |
| `resp.Data` | `nil` | the worker's payload |
| `resp.Result()` | `nil, ErrWorkFail` | `payload, ErrWorkException` |

So check your job handlers for two things: a `switch resp.DataType` without a
`case client.WorkException` now drops those responses silently, and retry logic
keyed on `err == client.ErrWorkFail` no longer fires for exceptions.

To keep the old behaviour, opt out before creating any client:

```go
client.DefaultExceptions = false
```

`(*Client).ExceptionsEnabled()` reports whether the job server actually
acknowledged the option. A server that refuses or ignores it is not an error:
the client degrades to the old `WORK_FAIL` behaviour and stays usable.

Note the worker side of this: `gearman-go` sends a `WORK_EXCEPTION` only when
the job function returns a non-empty `data` *and* an error. `return nil, err`
still produces a `WORK_FAIL`, and the text of `err` never goes over the wire —
put anything the client needs to see in `data`.

## Workers on several job servers

A worker can register with more than one job server: call `AddServer` once
per server. A job submitted to any of them can then reach the worker.

```go
w := worker.New(worker.OneByOne)
w.ErrorHandler = func(e error) {
	log.Println(e)
	var dc *worker.WorkerDisconnectError
	if errors.As(e, &dc) {
		// Retry with a backoff of your own; Reconnect returns
		// worker.ErrClosed once the worker is closed.
		go dc.Reconnect()
	}
}
w.GrabTimeout = 15 * time.Second // the default; see below
w.DialTimeout = 2 * time.Second  // default 10 s
w.AddServer(worker.Network, "10.0.0.5:4730")
w.AddServer(worker.Network, "10.0.0.6:4730")
w.AddFunc("ToUpper", ToUpper, worker.Unlimited)

if err := w.Ready(); err != nil {
	log.Fatal(err)
}
go w.Work()
```

### One job request at a time

A worker with a job limit (`worker.OneByOne`, or `worker.New(n)`) keeps at
most one `GRAB_JOB` outstanding across all its servers, and only while it has
a free slot; for `OneByOne` that means while no job runs. So a job on a
second server is never assigned to a busy worker and held behind the running
job: it stays at its server, where an idle worker can take it.

The worker keeps a queue of servers that are owed a grab: a server that woke
it with a `NOOP`, and the server that just gave it a job. It grabs them one at
a time and moves to the next one after a `NO_JOB`, the way libgearman does.
The order is not strictly alternating. When a job ends, the server that gave
it is queued at once and grabbed first, while a `NOOP` that another server
sent during the job is only queued when the worker reads it, after that
grab. That other server can therefore wait one extra job, from the first
server; after that the servers take turns. No server is starved.

A job server answers a grab within milliseconds. If the outstanding grab gets
no answer within `GrabTimeout` (default `DefaultGrabTimeout`, 15 s), the server
is taken to be dead or hung: a crashed host without a reset keeps its TCP
connection "open" for about 15 minutes, and a hung server forever. The worker
then closes that server's connection, reports `grab on <server> not answered
within <timeout>` and a `WorkerDisconnectError` to the `ErrorHandler`, and
grabs the next server. Without this deadline one silent server would keep the
worker from all the others. The deadline only catches a server that stays
silent: while bytes keep arriving on that connection, as with a large job on a
slow link, it starts again. An `ERROR` in reply to the grab also ends it: the
worker goes to sleep on that server (`PRE_SLEEP`) and grabs the next one.
A lost connection ends the grab at once, before the `ErrorHandler` runs, so a
handler that reconnects synchronously does not delay the next grab.

### Lost connections

Every packet carries the connection it arrived on, and each connection has
its own read loop (calling `Reconnect` twice for one loss cannot leave two
readers on one connection). When a connection is lost, closed by the server,
by the network or by the grab deadline:

- a job assigned on it that has not started yet is not run. The worker
  reports `job <handle> skipped` to the `ErrorHandler`. The job server
  requeued it when the connection dropped, so it runs once, on whichever
  worker grabs it next (this one too, after its reconnect);
- a job that was already running when its connection dropped still finishes,
  but its result is not sent on the new connection (the job server would
  answer with an `ERROR` packet, code `job_not_found`), and neither is
  anything it sends with `SendData`, `SendWarning` or `UpdateStatus`. The
  worker reports `result of job <handle> dropped`. The job server requeued
  that job too, so it **runs again**, on any worker, possibly this one after
  its reconnect;
- with `gearmand --job-retries=N`, each such requeue counts as a retry: at the
  limit gearmand fails the job (the client gets `WORK_FAIL`) instead of
  running it again;
- a `GRAB_JOB` that was outstanding on it no longer blocks the other servers.
  A loss the worker never notices (no reset, no answer) is what the grab
  deadline is for.

`(*WorkerDisconnectError).Reconnect` dials without holding a lock. A dial that
hangs blocks neither the other servers nor `Close`, and it ends after
`DialTimeout` (default `DefaultDialTimeout`, 10 s; `Ready` uses the same
timeout). After `Close`, `Reconnect` closes the new connection again and
returns `worker.ErrClosed`.

`Ready()` connects the servers in order. When one fails, it now closes the
connections it already opened before returning the error. Before, those
stayed open, because `Close` does nothing until `Work` runs.

### Upgrading

No signatures change. New exported names: `worker.ErrClosed`, the fields
`Worker.GrabTimeout` and `Worker.DialTimeout`, and the constants
`DefaultGrabTimeout` and `DefaultDialTimeout`.

| | before | now |
|---|---|---|
| limited worker, several servers | grabs on every server that wakes it, also during a job | at most one outstanding grab, only while a slot is free |
| limited worker, grab without an answer | waits for it as long as the connection stays open | after `GrabTimeout` without a byte from that server the connection is closed and the next server grabbed |
| limited worker, `ERROR` in reply to a grab | the worker stops grabbing | `PRE_SLEEP` on that server, next server grabbed |
| limited worker, after `Reconnect` | sends `GRAB_JOB` | sends `PRE_SLEEP`; the server wakes it with a `NOOP` when it has work |
| job or result of a lost connection | run and sent anyway | dropped, reported to the `ErrorHandler` |
| read error that is neither a `net.OpError` nor `io.EOF` | the agent redialled on its own, without registering its functions again | a `WorkerDisconnectError` like any lost connection; the `ErrorHandler` reconnects |
| connect in `Ready` and `Reconnect` | no timeout (the OS connect timeout, about 2 minutes) | `DialTimeout` |
| `Reconnect` after `Close` | reconnected | `worker.ErrClosed` |
| `Ready()` failing on a later server | earlier connections left open | earlier connections closed |

An `Unlimited` worker keeps its grab behaviour: it grabs on every server as
soon as that server wakes it, and right after a reconnect, without a grab
deadline. The other rows (lost connections, the read error, the dial timeout,
`Reconnect`, `Ready()`) apply to every worker.

Branches
========

Version 0.x means: _It is far far away from stable._

__Use at your own risk!__

 * master current usable version
 * 0.2-dev Refactoring a lot of things
 * 0.1-testing Old API and some known issues, eg. [issue-14](https://github.com/mikespook/gearman-go/issues/14)

Contributors
============

Great thanks to all of you for your support and interest!

(_Alphabetic order_)
 
 * [Alex Zylman](https://github.com/azylman)
 * [C.R. Kirkwood-Watts](https://github.com/kirkwood)
 * [Damian Gryski](https://github.com/dgryski)
 * [Gabriel Cristian Alecu](https://github.com/AzuraMeta)
 * [Graham Barr](https://github.com/gbarr)
 * [Ingo Oeser](https://github.com/nightlyone)
 * [jake](https://github.com/jbaikge)
 * [Joe Higton](https://github.com/draxil)
 * [Jonathan Wills](https://github.com/runningwild)
 * [Kevin Darlington](https://github.com/kdar)
 * [miraclesu](https://github.com/miraclesu)
 * [Paul Mach](https://github.com/paulmach)
 * [Randall McPherson](https://github.com/rlmcpherson)
 * [Sam Grimee](https://github.com/sgrimee)

Maintainer
==========

 * [Xing Xing](http://mikespook.com) &lt;<mikespook@gmail.com>&gt; [@Twitter](http://twitter.com/mikespook)

Open Source - MIT Software License
==================================

See LICENSE.
