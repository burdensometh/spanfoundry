# SpanFoundry

SpanFoundry collects completed spans from distributed HTTP services, assembles causal graphs as parents arrive, and saves graph revisions and tail sampling decisions in a segmented v2 archive. A collector and a separate HTTP page receiver provide query and delivery interfaces. Builds require Linux and Go 1.23 or later. The Go standard library supplies all dependencies.

## Run

```sh
mkdir -p bin var
go build -o bin/spanfoundry ./cmd/spanfoundry
bin/spanfoundry receive -data var/receiver -listen 127.0.0.1:8081
# In a second terminal
bin/spanfoundry serve -data var/archive -listen 127.0.0.1:8080 \
  -target local=http://127.0.0.1:8081/v1/pages
# In a third terminal
go run ./demo -collector http://127.0.0.1:8080
curl -s http://127.0.0.1:8080/v1/traces
curl -s -H 'Content-Type: application/json' -d '{"target":"local","limit":2}' \
  http://127.0.0.1:8080/v1/export
curl -s http://127.0.0.1:8081/v1/pages
```

Use fresh data directories for the three-hop demo. It computes real spans for the gateway, checkout, and inventory HTTP calls, then submits complete, missing-parent, and late-parent fixtures. Use `spanfoundry submit -input batch.json` to write a native batch at the collector, or add `-otlp` to transmit the same batch through the OTLP JSON entry point.

## Collector API

| Request | Parameters or body | Result |
|---|---|---|
| `POST /v1/traces` | Narrow OTLP JSON, `X-SpanFoundry-Source` and `X-SpanFoundry-Sequence` | OTLP success JSON with generation and counts in response headers |
| `POST /v1/batches` | `source`, positive `sequence`, and `spans` | v1 native receipt after sync |
| `GET /v1/traces` | Optional `generation`, `from`, `until`, `after`, `service`, `limit`, `kept` | Trace summaries in lexical trace-ID order with I/O counts |
| `GET /v1/traces/{id}` | Optional `generation`, `service`, `ancestors` (span ID) | Graph, decision, critical path, and optional parent chain |
| `GET /v1/traces/{id}/history` | Optional `generation` | Revision generations up to the cut |
| `GET /v1/traces/{id}/diff` | `from` and optional `through` | Differences between two cuts, including resolved parent references |
| `GET /v1/traces/{id}/topology` | Optional `generation` | Services and inter-service edges of the selected trace |
| `GET /v1/traces/{id}/spans/{span}/timing` | Optional `generation` | Local interval bands, active child count, exclusive time, and unaligned child clocks |
| `POST /v1/traces/{id}/seal` | Empty request | Fixed terminal revision |
| `GET /v1/policies`, `GET /v1/policies/active` | Optional `generation`, plus required `at` on `/active` | Policy versions or policy selected at a wall-clock time |
| `POST /v1/policies` | `version`, `effectiveUnixNano`, `defaultKeepBasisPoints`, optional ordered `rules` | Activation commit generation |
| `POST /v1/export` | Target name, `limit`, optional `generation`, `after`, `service`, `window` | Page, destination receipt, and commit generation |
| `GET /v1/deliveries`, `GET /v1/deliveries/{target}/checkpoint` | Optional `target` on list | Confirmed pages or latest confirmed cursor for target |
| `GET /v1/sources/{source}` | Optional `generation`, commit cursor `after`, and `limit` | Source progress and original batch locations |
| `GET /v1/deliveries/{target}/reconcile` | Optional page ID `after` and `limit` | Compares locally confirmed pages with receiver readback |
| `GET /v1/status`, `GET /v1/archive/{generation}` | No query parameters | Source watermarks or raw decoded transaction and file offset |

The receiver implements `POST /v1/pages`, `GET /v1/pages`, and `GET /v1/pages/{id}`. Its receipt identifies the exact payload. Retransmitting the same page ID returns the original receipt. The collector accepts configured target names. Keep the same generation and filters and use the prior `next` field to continue a fixed read.

A span carries a lower-case nonzero 16-byte trace ID, nonzero 8-byte span ID, optional parent ID, service, operation, source, clock, interval and status. The parent field is a three-way statement and the archive preserves exactly which form arrived: an explicit empty parent (`"parentSpanId": ""`) declares a true root, an absent parent field leaves the root evidence unknown, and a declared parent ID names the span's causal parent. Graphs and queries honor that distinction: only an explicit empty parent counts as a root, an omitted parent field is reported as unknown root evidence (`unknownRoots` in summaries and projections), and a declared parent that has not arrived is still shown with its concrete ID. A trace is complete only when it has exactly one explicit root and no unknown or missing parentage. The OTLP subset supports resource `service.name`, optional `spanfoundry.clock`, scope envelopes, completed spans and scalar attributes. Time fields in OTLP are decimal strings. Native spans use `startUnixNano`, `endUnixNano`, `traceId`, `spanId`, `parentSpanId`, `name`, `service`, `source`, `clock`, `status` and optional string `attributes`. Queries use half-open windows over the earliest member start. Clocks within a domain can be compared for local interval overlap. Cross-domain path edges carry an uncertainty marker. Exported path IDs are computed on the shipped projection using inclusive durations.

The default policy keeps all traces. An activated policy selects the first matching rule, followed by the default deterministic rate. A rule accepts `name`, optional `service`, `requireError`, `onlyComplete`, `minDurationNanos`, and `keep`. A published decision reopens with its original keep bit and unknown rationale.

## Archive and checks

After stopping the collector, inspect its archive:

```sh
bin/spanfoundry archive status -data var/archive
bin/spanfoundry archive verify -data var/archive
bin/spanfoundry archive record -data var/archive -generation 1
bin/spanfoundry archive trace -data var/archive -trace TRACE_ID
go test ./...
go test ./query -run '^$' -bench 'Benchmark(HighFanoutPath|LateParentMerge|LongHistoryWindow)$' -benchtime=3x -benchmem
```

Each segment starts with `SPNFV2\r\n`. Each frame has a big-endian body length and CRC32C, followed by the original JSON transaction. One batch frame includes the original per-source batch and all revisions published by that batch. Other frames record policy changes, seals, and confirmed deliveries. Every stored revision carries an explicit `rootEvidence` manifest classifying each member's parent statement as `explicit-root`, `unknown`, or `declared-parent`. A writable reopen truncates an incomplete final frame and a read-only verify reports it. Complete bad-checksum records fail reopen. The local collector assumes a trusted network or a separately configured authenticating proxy.

## Migrating v1 archives

Archives written by v1 binaries (`SPNFV1\r\n` segments) open read-only in this version, so old graphs can be inspected across the format boundary: summaries and projections already separate true roots from unknown root evidence there. To keep serving writes, migrate the archive to v2:

```sh
bin/spanfoundry archive migrate -data var/archive-v1 -to var/archive
```

The migration reads the original v1 frames and re-encodes every record in generation order, preserving the original spans and each generation's arrival order. Each revision gains its explicit root evidence manifest, and its state is re-derived under the v2 rule, so a graph v1 called complete is re-judged incomplete when its only root candidate omitted the parent field. The source archive is left untouched; an incomplete final frame left by a crashed v1 writer is ignored, the way a writable reopen would have truncated it. Migration is deterministic and resumable: if it stops halfway, rerun the same command — completed generations are recognized, the rest are appended identically, and repeated runs converge to the one-shot result. Every historical generation remains queryable in the migrated archive. A v1 directory opened for writing is refused with a migration hint.

For a disposable archive, `serve` accepts a deterministic fault selected by `-fault-kind`, `-fault-generation`, `-fault-stage before-append|before-sync|after-sync`, and `-fault-mode error|exit`. Error mode before sync rolls back the append. Error mode after sync reports the committed generation. Exit mode stops with code 86 at the selected point, useful at `after-sync` for process-level reopen validation. A crash before a sync has platform-dependent physical persistence.
