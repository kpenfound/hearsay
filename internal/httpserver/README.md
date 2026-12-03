# internal/httpserver

The lifetime of the services' HTTP listeners. The API, the connectors service,
the worker probes and the [private control](../control/README.md) server serve
through it, so all four stop under the same rule.

What belongs here: serving a configured `http.Server` on an open listener until
the context is cancelled or the listener fails, the shutdown that follows, and
joining the accept loop before returning. Shutdown treats a connection by what
it has delivered.

- A request whose handler has started, such as an event being durably accepted,
  gets `Grace` (five seconds) to finish and answer.
- A connection that has delivered no complete request is closed at once.
  `http.Server.Shutdown` alone waits five seconds for one, which is all of
  `Grace`.

A shutdown that exceeds `Grace` closes the server and returns the error. `Serve`
replaces the server's `ConnState`.

What does not:

- **Routes, authentication and readiness.** The caller builds the handler. Probe
  policy is in `internal/service`.
- **Server limits and request contexts.** The caller sets timeouts, header
  limits and `BaseContext`, so it decides whether cancellation reaches started
  requests.
- **Opening listeners.** The caller opens the listener and reports its address.
  `Serve` closes it.
- **Other goroutines.** A service joins its own runtimes, watches and
  projections.
- **The tailnet listener.** [`internal/tailnet`](../tailnet/README.md) owns that
  node and its server.
