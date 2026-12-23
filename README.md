# erio

Epoll Reactor-based TCP I/O framework [[Korean](README.ko.md)]


## Background

### Problems with the Idiomatic Go Network Model

Go's idiomatic network handling model works well for short-lived requests. However, workloads that require persistent sessions, per-session timers, and external pushes together are a different matter.

In Go's idiomatic network handling model, maintaining such sessions requires additional synchronization. In this case, design and implementation complexity does not disappear, but increases further.

In both implementation and production, enforcing concurrency rules through structure matters more than whether the code looks idiomatic. **Adhering to idiomatic conventions does not justify crashes or non-reproducible bugs.**

### Excluding Go Idioms That Do Not Follow Conventional Software Development Principles

Go's idiomatic practices—such as single-letter variable names, reliance on zero values without constructors, implicit contracts, and scattered combinations of channels and flags—would be strongly criticized in other language ecosystems or ordinary projects for undermining maintainability and breaking invariants if pushed as default conventions.

erio is written to prioritize **architectural invariants, concurrency safety, analyzability, and readability for maintenance** over conventional Go idioms. In particular, this codebase was developed to maintain structural consistency and limit defects in a development workflow where both humans and multiple AI sessions implement, review, and debug from partial code excerpts.

* **Using contract-fixed synchronization primitives instead of channels, sync.WaitGroup, and bool state flags**
  * Combining channels, sync.WaitGroup, and bool flags looks concise on the surface, but widens hidden failure paths such as combinatorial state explosion as flags grow, TOCTOU races, panics from sending to or double-closing closed channels, goroutine leaks, and Add/Wait races.
  * erio restricts lifecycle state transitions and synchronization to verified single-purpose primitives in the internal package (StateGuard, Holder, Signal, SignalVal), reducing possible interleavings and enforcing concurrency invariants through the code structure itself.
* **Excluding single-letter or abbreviated variable names and using explicit expressions (this receiver, == false, explicit integer widths)**
  * Short variable names and implicit negations (!) save keystrokes while writing, but increase the cost of context recovery and the risk of confusing variables during reviews, debugging, and edits based on partial file excerpts.
  * Using full, role-revealing identifiers (such as listenAddrPort, registerCommandQuota, and abortiveCloseTimeout), a consistent receiver name (this), explicit negative comparisons (== false), explicit-width integer types (uint32, int32, uint64), and compile-time interface assertions makes the intent of each line immediately clear without jumping back to declarations and improves search and partial-edit accuracy.
* **OOP-based unidirectional control and misuse prevention instead of implicit idioms**
  * Rather than relying on zero values or implicit initialization, erio applies explicit constructors, private state encapsulation, the Single Responsibility Principle (SRP), and unidirectional control flow to catch misuse early and keep the impact of changes localized.
* **Quality consistency in multi-session AI collaboration**
  * When multiple AI sessions divide implementation and independent review, leaving conventions to language idioms causes the structure to fragment rapidly according to each model's habits.
  * Strict naming and synchronization constraints introduce slight friction during initial code generation, but the practical benefits—lower concurrency complexity, faster context recovery on partial reads, and objective review criteria—far outweigh that cost.

## Introduction

erio is a framework designed for the **invariance of session connection state** and the **serialized processing of session events**, guaranteeing that each session is always processed on the same goroutine.

It implements the Reactor pattern with Linux epoll for I/O multiplexing and runs in an event-driven manner without creating a goroutine per connection.

erio is a good fit for the following use cases:

* When you need to maintain sessions and want to modify a session's data from within that session without locks (e.g., sync.Mutex).
* When you need independent per-session timers (e.g., idle connection detection, authentication timeouts) without locks or complex code.
* When you need safe asynchronous event delivery from external goroutines to the session-processing goroutine (via HandlerContext methods).

## Requirements

- **Linux**: Uses epoll and eventfd.
- **Go 1.25.0 or later**: The version currently specified in go.mod.
- **External dependency**: golang.org/x/sys (used for cache-line padding in internal.Holder).

## Key Features

* **Serialized processing of session events**
  * Connection, receive, read close (peer half-close), write/write-completion, multi-timer, user events, wake, and close events are processed serially on the same Reactor goroutine, so event callbacks of the same session never run concurrently.
* **Multiple listen addresses and connection distribution**
  * You can register multiple addresses and ports, and assign accepted connections to multiple Reactors in round-robin order.
* **Accept error exponential backoff**
  * Repeated AcceptTCP errors wait with exponential backoff (default 5ms to 1s, configurable via Builder.WithAcceptErrorBackoff) to prevent busy-loop retries, reset on the next successful accept, and wake immediately on Stop.
* **Multi-session handling without per-connection goroutines**
  * Instead of using send/receive goroutines per connection, each Reactor receives events through epoll, identifies the ClientHandler of the connection where the event occurred, and processes it.
* **Write completion timing**
  * On the same goroutine that handles session events, you can use OnWritten(streamID) to confirm that data submitted through Write has been fully handed off to the kernel, then continue with the next write.
* **Multiple timers per session**
  * On the same goroutine that handles session events, you can use timer keys with SetTimeout(timerKey, timeout) and OnTimeout(timerKey) to manage response wait times, idle-connection timeouts, and authentication time limits separately.
* **Session control from other goroutines**
  * HandlerContext's Write, SetTimeout, UnsetTimeout, Close, AbortiveClose, PostUserEvent, and Wake can be called from other goroutines without any extra work (such as synchronization).
* **Asynchronous delivery of user data to a target session**
  * User-defined data can be sent asynchronously from another goroutine to any session and received in that session on the goroutine the session runs on.

## Performance

These are simple measurements for performance comparison; **both the client and the server were run and measured on the same local machine.**

Both erio and gnet use their public APIs to send one response per received packet (one 'Write()' call per received packet).

* AMD Ryzen™ 9 7945HX (32 logical cores), CPU clock 2.85GHz to 3.7GHz
* 6 cores (1 Acceptor, 5 Reactors) / Clients: 25 separate processes

### 8-byte response

After receiving data from a client, the test server sends an 8-byte acknowledgment for each packet.

#### erio

| Client<br />message <br />size | Pipelined<br />requests<br /> per client |       **TPS** | Avg TPS<br /> per Reactor | Receive<br /> throughput | Messages<br /> processed | Elapsed<br /> time |         CPU / RSS |
| -----------------------------: | ---------------------------------------: | ------------------: | ------------------------: | -----------------------: | -----------------------: | -----------------: | -----------------: |
|                      300 bytes |                                      100 | **1,980,159** |         **396,032** |              594.05 MB/s |               59,409,288 |           30.002 s | 499.9% / 14.27 MiB |
|                      300 bytes |                                       10 | **1,129,571** |         **225,914** |              338.87 MB/s |               33,889,523 |           30.002 s | 501.7% / 14.04 MiB |
|                      300 bytes |                                        1 |   **313,880** |          **62,776** |               94.16 MB/s |                9,416,825 |           30.001 s | 501.7% / 14.10 MiB |
|                    1,000 bytes |                                      100 | **1,959,974** |         **391,995** |            1,959.97 MB/s |               58,800,927 |           30.001 s | 499.9% / 15.25 MiB |
|                    1,000 bytes |                                       10 | **1,120,103** |         **224,021** |            1,120.10 MB/s |               33,603,945 |           30.001 s | 501.8% / 13.92 MiB |
|                    1,000 bytes |                                        1 |   **313,613** |          **62,723** |              313.61 MB/s |                9,408,830 |           30.001 s | 501.8% / 13.14 MiB |

> Send, receive, and response-check counts all matched, with 0 errors. CPU usage counts one logical CPU as 100%.

#### gnet v2.10.0

| Client<br />message <br />size | Pipelined<br /> requests<br /> per client |     **TPS** | Avg TPS<br /> per Reactor | Receive<br /> throughput | Messages<br /> processed | Elapsed<br /> time |         CPU / RSS |
| -----------------------------: | ----------------------------------------: | ----------------: | ------------------------: | -----------------------: | -----------------------: | -----------------: | -----------------: |
|                    1,000 bytes |                                       100 | **530,792** |         **106,158** |              530.79 MB/s |               15,926,220 |           30.005 s | 502.5% / 11.50 MiB |
|                    1,000 bytes |                                         1 | **311,798** |          **62,360** |              311.80 MB/s |                9,354,398 |           30.001 s | 503.4% / 14.56 MiB |

### 65536-byte response

After receiving data from a client, the test server sends a 65536-byte acknowledgment for each packet.

#### erio

| Client<br />message <br />size | Pipelined<br />requests<br /> per client |     **TPS** | Avg TPS<br /> per Reactor | Receive<br /> throughput | Messages<br /> processed | Elapsed<br /> time |           CPU / RSS |
| -----------------------------: | ---------------------------------------: | ----------------: | ------------------------: | -----------------------: | -----------------------: | -----------------: | ------------------: |
|                    1,000 bytes |                                      100 | **123,300** |          **24,660** |              123.30 MB/s |                3,701,594 |           30.021 s | 501.9% / 266.00 MiB |
|                    1,000 bytes |                                        1 | **143,270** |          **28,654** |              143.27 MB/s |                4,298,296 |           30.001 s |  501.7% / 21.25 MiB |

> The high RSS(266.00MiB) at 1,000 bytes with 100 pipelined requests is because the per-session write buffer was set to 65536*100 instead of making use of OnWritten.

#### gnet v2.10.0

| Client<br />message <br />size | Pipelined<br /> requests<br /> per client |     **TPS** | Avg TPS<br /> per Reactor | Receive<br /> throughput | Messages<br /> processed | Elapsed<br /> time |          CPU / RSS |
| -----------------------------: | ----------------------------------------: | ----------------: | ------------------------: | -----------------------: | -----------------------: | -----------------: | -----------------: |
|                    1,000 bytes |                                       100 | **149,553** |          **29,911** |              149.55 MB/s |                4,489,290 |           30.018 s | 509.1% / 16.25 MiB |
|                    1,000 bytes |                                         1 | **148,704** |          **29,741** |              148.70 MB/s |                4,461,289 |           30.001 s | 503.1% / 10.25 MiB |

## Quick Start

erio **avoids implementation approaches that depend only on callbacks, such as the On{Event}(**onComplete func(...)**) pattern**.

Instead, it is designed so that users implement the interface's event callbacks themselves, and effort has gone into making the design hard to **misuse**.

> APIs of the form **On{Event}(onComplete func(...))**, which take a completion callback as an argument, leave additional concurrency problems for the user to solve.
>
> Therefore, unlike other frameworks, erio does not provide **default/empty method implementations or methods that take a callback function per event as an argument**.
>
> - OnUserEvent, OnWake, OnTimeout, and OnReadClose are exceptions, because whether to use them is the user's choice. OnUserEvent, OnWake, and OnTimeout do nothing by default, and OnReadClose calls Close by default.

### Echo Server Example

> You can use it as a template when building your own server.
> The code below is the same as examples/echo_server/main.go.

The following is a TCP echo server that sends received data back as is.

Embed HandlerContext, implement the event callbacks, and then register the Handler factory function with the Builder.

```go
// erio echo server example: sends received data back and closes the connection if nothing is received for 10 seconds.
package main

import (
	"context"
	"log"
	"net/netip"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/netiogreem/erio"
)

// Alias for HandlerContext.
type HandlerContext = erio.HandlerContext

// Per-connection handler.
// All EchoHandler(ClientHandler) callbacks are called on the same goroutine, so avoid long-running work.
type EchoHandler struct {
	*HandlerContext
	streamID int32 // ID that tells which Write completed in OnWritten
}

var _ erio.ClientHandler = (*EchoHandler)(nil)

// Timer key for idle monitoring. Timers are managed per connection.
const ALIVE_TIMER_KEY uint64 = 10

// Called each time the Acceptor accepts a connection.
// See: client_handler.go::ClientHandlerFactory
func EchoHandlerFactory(fd erio.FileDescriptor, listenAddr netip.AddrPort) (erio.ClientHandler, error) {
	// Send buffer 64KiB, command quota 64, abortiveCloseTimeout 0 (Close waits until all data is sent).
	// See: handler_context.go::NewHandlerContext
	handler, err := erio.NewHandlerContext(fd, listenAddr, 65536, 64, 0)
	if err != nil {
		return nil, err
	}

	return &EchoHandler{HandlerContext: handler, streamID: 0}, nil
}

// Called once after the connection is registered with the Reactor.
func (this *EchoHandler) OnConnect(context *HandlerContext) {
	log.Printf("%s connected, active clients: %d", context.PeerAddrPort(), context.Count())
	// Timers are one-shot; setting the same key again replaces the expiration time.
	if err := context.SetTimeout(ALIVE_TIMER_KEY, 10*time.Second); err != nil {
		log.Printf("%s timer setup error: %v", context.PeerAddrPort(), err)
	}
}

// receivedData changes after the callback returns, so copy it if you need to keep it.
func (this *EchoHandler) OnRead(context *HandlerContext, receivedData []byte) {
	if err := context.SetTimeout(ALIVE_TIMER_KEY, 10*time.Second); err != nil {
		log.Printf("%s timer setup error: %v", context.PeerAddrPort(), err)
	}

	log.Printf("%s received: %d", context.PeerAddrPort(), len(receivedData))
	this.streamID++
	// Copies the data into the send buffer and returns immediately. Write completion is reported through OnWritten with the same streamID.
	if err := context.Write(this.streamID, receivedData); err != nil {
		log.Printf("%s send error: %v", context.PeerAddrPort(), err)
		return
	}

	log.Printf("%s sent: %d, streamID:%d", context.PeerAddrPort(), len(receivedData), this.streamID)
}

// Called for each streamID whose data passed to Write has been successfully written to the kernel send buffer.
func (this *EchoHandler) OnWritten(context *HandlerContext, streamID int32, writtenBytes uint32) {
	log.Printf("%s write completed: streamID %d, written bytes %d", context.PeerAddrPort(), streamID, writtenBytes)
}

// Called when a timer expires.
func (this *EchoHandler) OnTimeout(context *HandlerContext, timerKey uint64) {
	log.Printf("%s timeout: timerKey %d", context.PeerAddrPort(), timerKey)
	// Only requests the close and returns. OnClose is called after the connection is cleaned up.
	if err := context.Close(); err != nil {
		log.Printf("%s close request error: %v", context.PeerAddrPort(), err)
	}
}

// Called when an error occurs while receiving, sending, or processing commands.
func (this *EchoHandler) OnError(context *HandlerContext, clientError error) {
	log.Printf("%s error: %v", context.PeerAddrPort(), clientError)
}

// Called once when the connection is removed.
// closeReason: ErrTCPReactorCloseRequested, ErrTCPReactorAbortiveClose, ErrTCPReactorAbortiveCloseTimeout, ErrTCPReactorHangup, or ErrTCPReactorStopped.
func (this *EchoHandler) OnClose(context *HandlerContext, closeReason error) {
	log.Printf("%s closed: %v", context.PeerAddrPort(), closeReason)
	log.Printf("active clients: %d", context.Count())
}

func main() {
	// Shuts down the server on Ctrl+C or SIGTERM.
	shutdown, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	reactorError := func(err error) { log.Print(err) }
	acceptError := func(err error) { log.Print(err) }

	server, err := erio.NewBuilder().
		WithReactor(erio.ReactorParam{Count: 3,
			EventBatchSize:       128,
			RegisterCommandQuota: 1024,
			CommandReserveSize:   4096,
			ReadBufferSize:       32 * 1024, // Receive buffer of each Reactor.
			ErrorCallback:        reactorError}).
		// Accepts connections on two addresses.
		WithListenAddress("127.0.0.1:2000").
		WithListenAddress("127.0.0.1:3000").
		WithAcceptErrorCallback(acceptError).
		WithClientHandlerFactory(EchoHandlerFactory).
		Build()

	if err != nil {
		log.Fatal(err)
	}

	if err := server.Start(); err != nil {
		log.Fatal(err)
	}

	log.Print("Listening on 127.0.0.1:2000, 127.0.0.1:3000. Press Ctrl+C to exit.")
	<-shutdown.Done()
	if err := server.Stop(); err != nil {
		log.Fatal(err)
	}
}
```

Run it from the erio/ directory.

```bash
go run ./examples/echo_server
```

### User Data Delivery Example

If you define an identifier and data in the command and deliver it with HandlerContext.PostUserEvent, you can receive the data in ClientHandler.OnUserEvent.

```Go
// User-defined data
type TaskCompleted struct {
	taskID uint64
	result string
}

// User handler
type MyHandler struct {
	*erio.HandlerContext
	taskID uint64
	result string
  ...
}

// From another goroutine, you can deliver a user-defined ID and data as follows.
// handler is the *erio.HandlerContext of the target session.
// PostUserEvent delivers the content asynchronously.
if err := handler.PostUserEvent(TaskCompleted{
	taskID: 123,
	result: "completed",
}); err != nil {
	log.Printf("failed to submit task completion command: %v", err)
}

// Handle the delivered data in the user handler as follows.
func (this *MyHandler) OnUserEvent(handler *erio.HandlerContext, userEventData any) {
	switch received := userEventData.(type) {
	case TaskCompleted:
		this.taskID = received.taskID
		this.result = received.result
		log.Printf("session=%s task=%d result=%s", handler.PeerAddrPort(), this.taskID, this.result)
	}
}
```

### Wake Example

Call HandlerContext.Wake to request execution of ClientHandler.OnWake on the session's Reactor goroutine without sending event data.

Multiple Wake calls before OnWake runs are recorded as a single request. Once OnWake starts, further Wake calls remain pending for the next execution.

```go
// Request from another goroutine.
// context is the *erio.HandlerContext of the target session.
if err := context.Wake(); err != nil {
	log.Printf("wake request failed: %v", err)
}

// Runs on the session's Reactor goroutine.
func (this *MyHandler) OnWake(context *erio.HandlerContext) {
	log.Printf("session=%s wake", context.PeerAddrPort())
}
```

---

## API

### Builder

* Builder is implemented as a fluent interface, so you can configure the server by chaining method calls.
  * If the configuration is valid, you get a TCPServer.
* WithReactor
  * Sets the number of Reactors, the per-Reactor event batch size, command queue capacity, and read buffer size, and the error callback.
  * A Reactor is an instance that processes Epoll events; due to the nature of syscall.Epoll, it occupies one thread.
  * ReactorParam
    * Count: The number of Reactors.
    * EventBatchSize: The maximum number of events received per epoll wait.
    * RegisterCommandQuota: The number of RegisterHandler requests accepted per event loop iteration. Beyond it, RegisterHandler returns ErrCommandMailboxRegisterQuotaExceeded and the Acceptor rejects the connection.
    * CommandReserveSize: The reserved size of the command queue.
    * ReadBufferSize: The receive buffer size of each Reactor.
    * ErrorCallback: Reactor error callback
* WithListenAddress(listenAddress string)
  * Registers a listen address in "IP:port" format. (e.g., 172.30.10.10:30010)
  * Host names are not resolved and are rejected by Build.
  * Call it again to add more listen addresses.
* WithAcceptErrorCallback
  * Sets the callback for errors that occur while accepting connections, creating Handlers, or requesting Reactor registration.
  * The callback is invoked in each Acceptor's accept loop goroutine.
* WithAcceptErrorBackoff(initialDuration time.Duration, maximumDuration time.Duration)
  * Sets the exponential backoff range applied after repeated AcceptTCP errors on every Acceptor (default 5ms to 1s).
  * Both durations must be positive and initialDuration must not exceed maximumDuration; setting them equal applies a fixed wait duration.
  * The backoff resets after a successful accept and wakes immediately when Stop is called. Validation runs at Build.
* WithClientHandlerFactory
  * Registers a Factory function that returns an implementation of the ClientHandler interface.
    * Factory function signature: func(fd FileDescriptor, listenAddress netip.AddrPort) (ClientHandler, error)
  * When a client connects, the Acceptor calls the Factory function, and the connection is attached to a Reactor.

```go
// ReactorParam is the configuration for the TCPReactor created by the Builder.
type ReactorParam struct {
	Count                uint32      // Number of Reactors (if 0, GOMAXPROCS-1, minimum 1)
	EventBatchSize       uint32      // Maximum number of events received per epoll wait
	RegisterCommandQuota uint32      // Register command queue limit
	CommandReserveSize   uint32      // Reserved size of the command queue
	ReadBufferSize       uint32      // Receive buffer size of each Reactor
	ErrorCallback        func(error) // Reactor error callback
}

// Creates a Builder with default AcceptTCP error backoff (5ms to 1s).
func NewBuilder() *Builder

// Sets the number of Reactors, the per-Reactor event batch size, command queue capacity, and read buffer size, and the error callback.
func (this *Builder) WithReactor(param ReactorParam) *Builder

// Adds a listen address. If the port is 0, it is assigned automatically at start.
func (this *Builder) WithListenAddress(listenAddress string) *Builder

// Sets the error callback for accepting connections, creating Handlers, and requesting Reactor registration.
func (this *Builder) WithAcceptErrorCallback(acceptErrorCallback func(error)) *Builder

// Sets the exponential backoff range applied after repeated AcceptTCP errors on every acceptor (default 5ms to 1s).
func (this *Builder) WithAcceptErrorBackoff(initialDuration time.Duration, maximumDuration time.Duration) *Builder

// Sets the Factory that creates a ClientHandler for each accepted connection.
func (this *Builder) WithClientHandlerFactory(factory ClientHandlerFactory) *Builder

// Creates a TCPServer from the configured Acceptors and Reactors.
func (this *Builder) Build() (server *TCPServer, err error)
```

### TCPServer

* Created by Builder.Build(), it manages accepting connections and starting and stopping the Reactors.
* Start() starts all Reactors and then starts listening.
* Stop() stops accepting new connections, stops all Reactors, waits for them to finish, and releases their epoll and eventfd resources. It returns ErrTCPServerStateNotRunning when the server is not running; otherwise it returns nil regardless of the stop results.
* If you specified port 0, you can query the port actually assigned after Start() succeeds.

```go
// Starts all Reactors and listeners.
func (this *TCPServer) Start() error

// Stops accepting connections, stops all Reactors, and releases their resources.
func (this *TCPServer) Stop() error

// Returns the number of ClientHandlers registered in all Reactors of the TCPServer.
func (this *TCPServer) HandlerCount() uint32

// Returns the addresses and ports being listened on.
func (this *TCPServer) ListenAddrPorts() []netip.AddrPort
```

### ClientHandler

All ClientHandler callbacks run on the same goroutine, keeping session events serialized.

erio avoids approaches that rely solely on callbacks, such as the On{Event}(onComplete func(...)) pattern. It therefore provides neither default/empty implementations nor per-event callback functions, except for the optional OnUserEvent, OnWake, OnTimeout, and OnReadClose methods. By default, OnUserEvent, OnWake, and OnTimeout do nothing, while OnReadClose calls Close.

* Users must implement the ClientHandler interface. A ClientHandler is created for each connection.
* ClientHandler must not be used from other goroutines.
  * When you need to send commands from another goroutine, you can safely use the HandlerContext owned by the ClientHandler.
* ClientHandler callbacks are called only from the TCPReactor's goroutine.

```Go
package erio

import (
	"github.com/netiogreem/erio/internal"
	"net/netip"
)

// FileDescriptor is the file descriptor of a connection socket, and is an alias of
// internal.FileDescriptor (int32).
type FileDescriptor = internal.FileDescriptor

// ClientHandlerFactory is the ClientHandler factory function that Acceptor calls for each accepted connection.
// fd is the FileDescriptor of the connection, and listenAddress is the listen address that accepted the connection.
// If it returns an error, a nil Handler, or a typed nil Handler, Acceptor rejects the connection.
type ClientHandlerFactory func(fd FileDescriptor, listenAddress netip.AddrPort) (ClientHandler, error)

// ClientHandler is the user-facing callback interface for handling client events in a TCPReactor.
// Users implement a handler that embeds HandlerContext.
// The handler is registered with the TCPReactor via ClientHandlerFactory,
// and when a socket event occurs, the TCPReactor calls the handler's callback for that event.
type ClientHandler interface {
	// OnConnect is called when the connection is established and registered with the Reactor.
	//
	//   - context: HandlerContext of the connection
	OnConnect(context *HandlerContext)

	// OnRead is called when data is received.
	// To keep the data after the callback, receivedData must be copied.
	//
	//   - context: HandlerContext of the connection
	//   - receivedData: received data
	OnRead(context *HandlerContext, receivedData []byte)

	// OnWritten is called when the data requested with HandlerContext.Write has been written to the kernel.
	//
	//   - context: HandlerContext of the connection
	//   - streamID: streamID defined by the user in the Write call
	//   - writtenBytes: number of bytes written
	OnWritten(context *HandlerContext, streamID int32, writtenBytes uint32)

	// OnUserEvent processes user event data submitted via HandlerContext.PostUserEvent.
	// It is optional for the user; HandlerContext provides an empty implementation.
	//
	//   - context: HandlerContext of the connection
	//   - userEventData: event data submitted by the user
	OnUserEvent(context *HandlerContext, userEventData any)

	// OnWake is called on the Reactor goroutine for a request submitted via HandlerContext.Wake.
	// It is optional for the user; HandlerContext provides an empty implementation.
	//
	//   - context: HandlerContext of the connection
	OnWake(context *HandlerContext)

	// OnTimeout is called when a timer set via HandlerContext.SetTimeout expires.
	// It is optional for the user; HandlerContext provides an empty implementation.
	//
	//   - context: HandlerContext of the connection
	//   - timerKey: key of the expired timer
	OnTimeout(context *HandlerContext, timerKey uint64)

	// OnError is called when an error occurs while handling an event.
	//
	//   - context: HandlerContext of the connection
	//   - clientError: error that occurred
	//
	// If TCPReactor registration fails, only OnError is called, and OnConnect and OnClose are not called.
	// If TCPReactor.RegisterHandler itself returns an error, no ClientHandler callback is called, and
	// the error is passed to the callback set with WithAcceptErrorCallback.
	OnError(context *HandlerContext, clientError error)

	// OnReadClose is called in the following cases:
	//  the client called CloseWrite
	//  the client called Close after receiving all data
	//
	// The server reads all data that the client sent before calling CloseWrite or Close
	// and passes it to OnRead before calling OnReadClose.
	// The connection remains open, so Write can still be used.
	// HandlerContext's default implementation calls Close to send the pending data
	// and then close the connection.
	//
	//   - context: HandlerContext of the connection
	OnReadClose(context *HandlerContext)

	// OnClose is called after the Reactor detaches the ClientHandler and calls close(handlerFD).
	//
	//   - context: HandlerContext of the connection
	//   - closeReason: reason the connection was closed
	//
	// closeReason is ErrTCPReactorCloseRequested if Close completes, ErrTCPReactorAbortiveClose if
	// AbortiveClose is processed, ErrTCPReactorAbortiveCloseTimeout if the pending write data is not
	// sent within abortiveCloseTimeout after Close, ErrTCPReactorHangup if the connection is lost, and
	// ErrTCPReactorStopped if TCPReactor is stopped.
	OnClose(context *HandlerContext, closeReason error)

	// GetCommandQuota returns the command limit.
	// It is a function implemented by HandlerContext.
	//
	// It returns the limit.
	GetCommandQuota() uint32

	// context returns the HandlerContext embedded in the Handler.
	//
	// It returns the HandlerContext pointer of the connection.
	context() *HandlerContext
}
```

### HandlerContext

* Must be embedded in a ClientHandler.
* HandlerContext is the type that controls a ClientHandler, and its methods, except Init() and Reset(), are thread-safe and can also be used from other goroutines.
* Calls to HandlerContext command methods (Write, SetTimeout, UnsetTimeout, Close, AbortiveClose, PostUserEvent, Wake) submit asynchronous requests to TCPReactor for serialized event handling. TCPReactor processes these requests and delivers them as ClientHandler events.

```Go
// Creates a HandlerContext for a client TCP connection.
// abortiveCloseTimeout is the time to wait for the pending write data to be sent after Close is called.
// If the data is not sent within this time, the connection is closed with a forced close (RST). 0 waits until all data is sent.
func NewHandlerContext(handlerFD FileDescriptor, listenAddrPort netip.AddrPort,
	writeBufferSize uint32, commandQuota uint32, abortiveCloseTimeout time.Duration) (*HandlerContext, error)

// Reuses the existing buffers, commandQuota, and abortiveCloseTimeout, and reinitializes the object with the given connection information.
// It is safe to call only before the handler is registered with the Reactor
// (before returning it from ClientHandlerFactory).
func (this *HandlerContext) Init(handlerFD FileDescriptor, listenAddrPort netip.AddrPort) error

// Clears all state except commandQuota and abortiveCloseTimeout, and sets handlerFD to -1.
// Buffers keep their capacity. If needed, call it last inside OnClose.
func (this *HandlerContext) Reset() error

// Returns the number of connected clients.
func (this *HandlerContext) Count() uint32

// Returns the address and port of the remote peer.
func (this *HandlerContext) PeerAddrPort() netip.AddrPort

// Returns the listen address and port that accepted the connection.
func (this *HandlerContext) ListenAddrPort() netip.AddrPort

// Returns the command quota of this session (commandQuota of NewHandlerContext).
func (this *HandlerContext) GetCommandQuota() uint32

// Copies the data into the send buffer and submits a send command. The streamID identifies it in OnWritten.
func (this *HandlerContext) Write(streamID int32, buffer []byte) error

// Submits a command to set or replace the timer for the given key.
// One call does not invoke OnTimeout repeatedly; it is one-shot.
func (this *HandlerContext) SetTimeout(timerKey uint64, timeout time.Duration) error

// Submits a command to unset the timer for the given key.
func (this *HandlerContext) UnsetTimeout(timerKey uint64) error

// Submits a user command and delivers it to ClientHandler.OnUserEvent on the session's Reactor goroutine.
func (this *HandlerContext) PostUserEvent(userEventData any) error

// Requests OnWake on the session's Reactor goroutine without using the command quota.
// Repeated requests are combined until immediately before OnWake; calls during OnWake can request another callback.
// A nil return does not guarantee callback execution. If the Handler is removed before processing, OnWake is skipped.
func (this *HandlerContext) Wake() error

// Records the closed state first, then sends a Close request to the Reactor.
// Sends all data passed to Write, then closes the connection.
// If abortiveCloseTimeout is not set (0), the connection is closed only after all data has been sent.
// If abortiveCloseTimeout is set and the data is not sent within abortiveCloseTimeout, the connection is forcibly closed (RST).
func (this *HandlerContext) Close() error

// Requests that the connection be forcibly closed (RST).
// Can be requested even while a Close() request is already waiting for the remaining data to be sent.
// Even data reported as complete via OnWritten is discarded if it has not been delivered to the peer.
func (this *HandlerContext) AbortiveClose() error

// Default implementation of ClientHandler.OnUserEvent. It does nothing.
func (this *HandlerContext) OnUserEvent(context *HandlerContext, userEventData any)

// Default implementation of ClientHandler.OnWake. It does nothing.
func (this *HandlerContext) OnWake(context *HandlerContext)

// Default implementation of ClientHandler.OnTimeout. It does nothing.
func (this *HandlerContext) OnTimeout(context *HandlerContext, timerKey uint64)

// Default implementation of ClientHandler.OnReadClose. It requests Close.
func (this *HandlerContext) OnReadClose(context *HandlerContext)

// Reports whether the session is closed or a close is requested.
func (this *HandlerContext) IsClosed() bool

// Reports whether the session is usable.
func (this *HandlerContext) IsOpen() bool

// Reports whether AbortiveClose was requested.
func (this *HandlerContext) IsAbortiveClosed() bool

// Returns the size of the data passed to Write that has not yet been written to the socket.
func (this *HandlerContext) UnwrittenSize() uint64
```

It can be used as follows.

```Go
type MyHandler struct {
	*HandlerContext
	.....
}

func (this *MyHandler) OnConnect(context *HandlerContext) {
	......
}

func (this *MyHandler) OnRead(context *HandlerContext, receivedData []byte) {
	......
}

func (this *MyHandler) OnClose(context *HandlerContext, closeReason error) {
	......
}

.....
```

---

## Caveats

* **Do not block for long in event callbacks.**
  * ClientHandler sessions assigned to the same Reactor are processed on a single goroutine. Long computations, synchronous DB queries, time.Sleep, or infinite retries inside a callback delay the processing of other sessions on that Reactor. Long transactions must be designed separately.
* **Do not use ClientHandler from other goroutines.**
  * ClientHandler is not safe to call from other goroutines. From other goroutines, use the control methods provided by HandlerContext.
* **Init() and Reset() on HandlerContext are not thread-safe.**
  * If needed, Init() must be called before registering with the Reactor (before returning from ClientHandlerFactory), and Reset() must be called last inside OnClose.
* **Copy the OnRead receive buffer if you need to keep it.**
  * receivedData in OnRead is a reused internal buffer. Copy it if you keep it after the callback or pass it to another goroutine. Write, on the other hand, copies the data into an internal buffer, so you can reuse the original buffer after it returns.
* **OnWritten does not mean the peer has received the data.**
  * It means the data has been fully handed over to the local kernel. To confirm the peer's receipt or the completion of application-level processing, you need a protocol-level response.
* **Close() sends the remaining data and then calls close(handlerFD).**
  * Close() records the closed state and submits a close request to the Reactor. The Reactor sends all remaining data, calls close(handlerFD), and then calls OnClose.
* **With abortiveCloseTimeout 0, Close waits as long as the peer does not read.**
  * Close() closes the connection only after all remaining data is sent. If the connection must be closed, set abortiveCloseTimeout or call AbortiveClose().

## License

Copyright (c) 2026 netiogreem <netiogreem@gmail.com>, <ty7swkr@gmail.com>

This project is licensed under the Mozilla Public License 2.0. See [LICENSE](LICENSE).
