# grpcmap

grpcmap checks whether an endpoint responds to gRPC, lists services through
server reflection when available, and can probe explicit RPC paths. It runs as
a standalone Go command. Only use it on systems you are authorized to assess.

## Build

Requires Go 1.24.1 or newer.

```sh
go build -o grpcmap .
./grpcmap --help
```

## Usage

Discover services on a local endpoint. The default port is 50051.

```sh
./grpcmap 127.0.0.1:50051
```

If your local server implements the standard gRPC health service, you can check
its `Check` method directly.

```sh
./grpcmap 127.0.0.1:50051 --no-reflection --probe grpc.health.v1.Health/Check -v
```

Targets can also come from `-i targets.txt`, `-t`, or stdin. `--probe-file`
reads one `Service/Method` path per line, with an optional leading slash.
A probe sends an empty protobuf message. Use methods suited to that request.

## Probe files

- [Ready-to-use probes](probes/list.txt) contains RPC paths you can load with
  `--probe-file probes/list.txt`.
- [Proto catalog](probes/proto-catalog.yaml) lists collected services and methods
  by repository, with source URLs and revisions for looking up the declarations.

Probe a long list against one target with several probes in flight:

```sh
./grpcmap api.internal:50051 --no-reflection --probe-file probes/list.txt --probe-concurrency 25
```

## Timeouts and pacing

| Flag | Scope | Default |
| --- | --- | --- |
| `--concurrency` | Targets in flight | 10 |
| `--probe-concurrency` | Method probes in flight per target | 1 |
| `--timeout` | Overall target deadline | 0 (disabled) |
| `--rpc-timeout` | Deadline per RPC | 1s |
| `--max-timeouts` | Timed-out RPCs before moving on to the next target | 5 |
| `--target-rate` | RPC starts per second per target | 0 (uncapped) |
| `--global-rate` | RPC starts per second across the scan | 0 (uncapped) |

Probes within a target run one at a time by default. Raise
`--probe-concurrency` to send several at once over the same connection. Results
keep probe order, and the missing-method control still finishes first.
Reflection and the control share the same rate and timeout limits as the
requested probes. Once `--max-timeouts` is reached no further probes start, but
those already in flight finish and are counted, so `timed_out_attempts` can
exceed the limit.

## Reading the output

- The target-level `grpc` finding means a gRPC response was detected.
- The `reflection` field indicates whether reflection succeeded. When it does,
  grpcmap reports the service names.
- A method is classified as supported when the RPC returns `OK` and clears the
  missing-method control. Application identification also requires comparing
  the response with what the application is expected to return.
- Before probing, grpcmap requests `/com.dont.exist.service/NonExistentMethod`.
  A probe that fails exactly like that control, with the same status code and
  message, is treated like `Unimplemented`: it is never listed, and the note or
  the tally counts it as answered like the missing-method control. The reply
  need not come from a gRPC server, since an HTTP front end's answer for a
  method that cannot exist counts too. A front end that rejects every path
  with one error is therefore reported in a line instead of a row per probe,
  and such a target cannot be mapped without credentials.
  `--no-probe-preflight` skips the control and turns this off.
- A probe that gets no gRPC answer at all, because an HTTP front end answered
  or the connection failed, also says nothing about its method. Like
  `Unavailable`, it is hidden until `-vv`, and the note quotes the reply, for
  example `Hidden: 212 without a gRPC answer, e.g. PermissionDenied "unexpected
  HTTP status code received from server: 403 (Forbidden)…". Run with -vv to
  see them.` Timeouts are left alone, since a method that alone hangs is worth
  seeing.
- Use `--verbose` (`-v`) for target misses and inconclusive probes. Method rows
  with code `Unimplemented` or `Unavailable` are hidden.
- Whenever probes are hidden, a gray note under the target counts them, quotes
  their most common answer, and names the flag that shows them if there is
  one, for example
  `Hidden: 4236 unavailable, e.g. "unexpected HTTP status code received from
  server: 429 (Too Many Requests)…". Run with -vv to see them.`
  `Unimplemented` is hidden at every level, because a server answers with it for
  each method it lacks; `Unavailable` is hidden up to `-v` for the same reason,
  as some servers and proxies answer every probe with it. A hidden `Unavailable`
  is still a probe the server never answered, for example when a load balancer
  rate-limits the scan with HTTP 429.
- Use `-vv` to show `Unavailable` rows as well. It prints a tally of every
  probed method by outcome instead of the note.
- Use `--json` for JSON Lines. Targets are emitted in input order. TLS probes accept any
  peer certificate and report its subject, issuer, and DNS names.
