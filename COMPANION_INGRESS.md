# Companion ingress prototype

This route carries complete bytes and an immutable manifest from a registered
`shotgun` connection to exactly one connected `socialite` companion. It runs
beside the screenshot router and has no tool call, Wicket, X parsing, archive,
retry queue, or browser integration. Socket names are self-declared routing
identities, not authentication.

`ingress-protocol` contains only the shared wire types, bounds, and validators.
`src/companion.rs` owns transient routing state. The receiver is the sibling
`../socialite` application. The prototype deliberately uses a local Cargo path
dependency; no package is published.

## Exchange

Packets have `what: "companion_ingress"`, `why`, `operation_id`, and `attempt_id`.
IDs are 1–64 ASCII letters, digits, hyphens or underscores. Producers should
choose globally unique operation IDs and fresh attempt IDs. Operations are in
one Socialite store namespace. A manifest has `version: 1`, an opaque `kind`,
decoded `bytes`, lowercase hexadecimal `sha256`, and an object `provenance`.
Socialite currently accepts `response` and `image` kinds without parsing cargo.

| Command | Additional fields | Reply |
| --- | --- | --- |
| `probe` | fresh correlation IDs only | direct `available` or missing/ambiguous refusal |
| `begin` | `manifest`, no binding | `ready` at offset zero, existing `stored`, or refusal |
| `chunk` | current `binding`, exact raw `offset`, canonical padded base64 `data` | `ack` with next raw offset |
| `finish` | current `binding` | `stored` receipt or `unconfirmed` |
| `lookup` | original `manifest`, fresh attempt, no binding | `stored`, `receiving`, `unknown`, or refusal |
| `abort` | current `binding` | ends the attempt; cannot revoke a receipt |

Before arming a review, registered Shotgun sends a fresh `probe` with bounded
`operation_id` and `attempt_id` correlation IDs, and no manifest, binding, cargo,
offset, receipt, or reason. These IDs identify the check; no evidence operation
is created. Easement echoes them exactly and answers directly from its current
registered-socket set: `available` for exactly one Socialite, otherwise
`rejected` with `missing_companion` or `ambiguous_companion`. Other source
identities receive `unregistered_ingress_peer`. The reply contains no binding
or credit. Probe allocates no route, consumes no transfer/lookup slot, and is
never forwarded to Socialite or answered with the general HTTP status document.
Availability is a point-in-time admission check, not a lease, receiver-health
proof, reservation, or promise that the peer remains connected. Every later
begin still performs its own exact selection and can fail honestly.

For begin and lookup, Easement assigns a fresh random `binding.route_id` plus
concrete `source` and `receiver` socket IDs, forwards the binding, and returns it
on replies. The
producer echoes that complete binding on chunks, finish, and abort. Both socket
IDs and the entire operation/attempt binding must match. Re-advertising a
connection ends its existing companion routes. Replacement connections cannot
take them over, and late replies cannot resurrect credit.

Only one chunk may await acknowledgement on each route. Ready/ack are temporary
credit, not durability. Finish requires exactly the declared byte count and
grants no more credit. Empty input uses begin, ready at zero, finish. Lookup is
an independent control route: `receiving` returns no offset or credit. A lookup
requires the full original manifest (at most 8 KiB), not the original bytes.
It does not retransmit or acquire anything.

The future helper retains that complete bounded immutable manifest in any
same-worker abandonment tombstone after discarding cargo. Worker loss also
loses that lookup capability. There is no digest-only lookup variant.

`stored` carries the immutable operation receipt and must match the requested
manifest. Changed intent is rejected while an operation is active or its
receipt exists. The receiver retains no permanent history for an uncommitted
stage that has been abandoned; producers must never reuse an operation ID with
different intent. A new observation of identical bytes has a new operation ID.

`rejected` describes a refused/ended attempt, not a historical assertion that
the evidence never existed. Once finish has been forwarded, a rejection is
reported as `unconfirmed`. Connection loss or deadline during opening, finish,
or lookup is also unconfirmed: begin may have found a historical receipt.
Absent/ambiguous companion, capacity, conflicts, offsets, and phase violations
have bounded reason codes. Malformed uncorrelatable envelopes close the socket.
No outcome triggers an automatic retry. A deliberate retry begins at zero with
retained bytes, unchanged intent, and fresh binding.

## Provisional limits

These are prototype choices, not measured product maxima or helper allowances.

| Resource | Limit |
| --- | --- |
| Raw chunk | 64 KiB (87,384 base64 characters at maximum) |
| Companion JSON envelope | 96 KiB |
| Serialized manifest | 8 KiB |
| Decoded bytes per operation, either kind | 2 MiB |
| Active transfers | 4 globally, 2 per producer |
| Aggregate declared transfer bytes | 8 MiB |
| Independent lookups | 8 globally, 2 per producer |
| Route inactivity deadline | 30 seconds per transition |
| Existing shared packet pump / socket send queues | 8 / 32 packets |

The router counts transfers generically. The future helper must reserve its
response and image allowances separately. The two-transfer allowance lets
response/control work progress when image credit is held. It does not by itself
provide browser acquisition or a complete process-memory limit.

Companion envelope preflight skips payload materialization before the ordinary
JSON decoder; the router checks canonical base64 length without allocating
decoded bytes. Ordinary WebSocket message/frame limits remain unchanged for
existing tools. Thus the 96-KiB application bound is enforced after the socket
library assembles a message, not before all WebSocket allocation. Packet fields
and manifests never enter Easement's diagnostic log.

The 30-second deadline only retires an attempt. It never authorizes the future
helper to discard unresolved bytes or start another review. Socialite's bounded
staging lease likewise concerns temporary receiver files, not producer policy.

## Validation

From this directory:

```sh
cargo test --offline
cargo build --offline
cargo test --offline --manifest-path integration/Cargo.toml
cargo test --offline --features test-support --manifest-path ../socialite/Cargo.toml -- --nocapture
```

Socket tests need local loopback networking. They launch disposable Easement
processes on ephemeral ports and direct logs into temporary directories with
`EASEMENT_LOG_DIR`; the default production log directory is unchanged.
`EASEMENT_TEST_BIN` can select another built Easement executable.

The new integration tests exercise the real route with Socialite's actual store
and a production Socialite process. A test bridge can withhold an individual
image acknowledgement while a response commits and lookup/status progresses;
it can also drop the final receipt before reconnecting. Synthetic data avoids
copying private captures into source. The production-process specimen is a
177,277-byte decoded Bookmarks-shaped JSON response and a valid 606,762-byte PNG,
requiring 3 and 10 chunks. One debug-build loopback run on 26 September 2026 took
107,114 and 279,417 microseconds respectively through durable receipt. These are
single-run prototype observations, not throughput guarantees, browser timings,
or peak-memory measurements.

The tests also cover duplicate lookup, changed intent, absent/ambiguous peers,
replacement of either endpoint, exact credit, malformed base64, gaps, overruns,
empty bytes, envelope/manifest/operation limits, receiver restart, and injected
filesystem failures. The pre-existing screenshot integration remains separate.
