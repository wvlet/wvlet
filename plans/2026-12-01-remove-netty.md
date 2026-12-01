# Remove Netty from the wvlet server

## Goals

- The JVM CLI pack ships no `uni-netty` or `io.netty` jar: 13 fewer jars, about 4 MB.
- `wvlet server` keeps its behavior: same options, RPC, auth, web UI, and loopback-only exposure.

## Background

- uni 2026.4.1's core already holds an HTTP/1.1 server ("built-in server") that `Http.server` starts when uni-netty isn't on the classpath. It shares the host check and error responses with uni-netty and runs each connection on a virtual thread.
- The built-in server refuses to start below JDK 24. The platform packages and Homebrew bundle Java 25, but the portable package is documented for JDK 17+. The user allowed upgrading to JDK 25+ on the grounds that the JDK is jlinked; the portable package isn't, and it is the one that takes the DuckDB and Snowflake connectors, so its floor is a separate approval item below.
- `wvlet server` sets only the name, port, and handler; everything else is a Netty default. It uses no WebSocket, SSE, streaming request, or filter. Auth, RPC, and the static web UI are wvlet's own handler code, which doesn't change. There is no SPA fallback today: an unknown path is 404.
- I ran 46 raw requests against both servers (malformed heads, body framing and limits, hosts, paths, auth headers, compression, keep-alive, shutdown with a request in flight). Same on both: bind address (127.0.0.1), Host allowlist (DNS rebinding gets 403), paths and headers as the handler sees them, the first of two `Authorization` headers, 400/414/431/505 answers, 4 KiB request line and 8 KiB header limits, and generic 500s that hide the exception message.

## Design

Lane: Standard — the server's exposure and auth are a security boundary, and packaging changes.

- Start the server through `Http.server`, and drop uni-netty. uni itself needs no change.
- Host stays `127.0.0.1`, with the same Host allowlist. Auth code is unchanged.
- Request body limit stays 64 KiB, set explicitly both as sent and as decompressed. The built-in server's defaults are 1 MiB and 64 MiB, and it decompresses before auth, so a small gzip body could otherwise expand to 64 MiB for an unauthenticated caller.
- Approval item: require JDK 25+ for the portable CLI package. On an older JDK, `wvlet server` stops with an error naming the needed and running versions, before opening stores; the other commands aren't blocked, and the published library jars keep JDK 17 bytecode.
- Differences to accept (all in the built-in server):
  - Stricter: two `Host` headers, folded headers, and a malformed gzip body get 400 (Netty answered 200 to all three).
  - Looser: a request with both `Content-Length` and `Transfer-Encoding` is framed by the latter and the connection closes (RFC 9112 §6.3); Netty answered 400. No byte after it is read as a second request, so it can't be used for smuggling on this connection.
  - Handlers run on one virtual thread per connection instead of a pool of 2 × cores. 100 concurrent 2 s calls took 2.0 s instead of 6.0 s. Long-polling workers no longer block other requests, but the number of concurrent handlers has no cap (approval item). Queries are still capped by the query queue; calls outside it, such as `getFlowGraph`, which compiles the work folder, are not. With a token set, only its holders reach a handler.
  - Recursion in a handler reached 123k frames instead of 32k in one run, so deep queries don't fail earlier.
  - A response write that makes no progress for 30 s closes the connection; Netty waited forever.
  - Rejections (403, 413, 501) close the connection; responses under 1 KiB aren't gzipped.
  - Shutdown waits for requests in flight in both, for up to 30 s, without Netty's 2 s quiet periods (1.5 s instead of 3.6 s).
- Timeouts that match: 30 s to receive a request, and 30 s idle before a kept-alive connection closes.
- Tests pin the security-relevant contract on the running server: loopback bind, Host check, body limit, and auth; a check on the pack's classpath keeps Netty out.
- Drop `jdk.jfr` from the jlink modules only if jdeps shows that nothing in the pack needs it. duckdb_jdbc and snowflake-jdbc also ask for it, but users add those to the portable package, which has no bundled runtime.

## Verification

- `cli/Runtime/managedClasspath` and the pack's lib hold no `uni-netty` or `io.netty` jar. Before: 45 files in lib, 13 of them Netty (4,066,333 bytes). The PR reports the numbers after.
- Server tests pass. From the pack with a jlink'd runtime: web UI in a browser, a query through the UI's RPC, `wvlet run -t wvlet --host localhost --port <n>`, and auth. The 46-request comparison is repeated with valid and oversized gzip bodies.
- Docs that mention Netty or the CLI's JDK 17 floor are updated. The build's own JDK floor becomes 25 for the server tests (CI already uses it).

## Alternatives and Why Not?

- **Keep Netty for JDK 17–23 servers.** Leaves the jars in the pack; the platform packages already run Java 25.
- **`com.sun.net.httpserver`.** Needs `jdk.httpserver`, and has no Host check or body limit.
- **Take the built-in server's 1 MiB body limit.** Useful for long queries, but a change of exposure; it can be its own PR.
