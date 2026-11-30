# SpanFoundry

SpanFoundry collects completed spans from distributed HTTP services, assembles causal graphs as parents arrive, and saves graph revisions and tail sampling decisions in a segmented v1 archive. A collector and a separate HTTP page receiver provide query and delivery interfaces. Builds require Linux and Go 1.23 or later. The Go standard library supplies all dependencies.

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
| `POST /v1/export` | Target name, `limit`, optional `generation`, `after`, `service`, `window`; `taskId` makes it durable | Page, destination receipt, commit generation, and task progress |
| `POST /v1/exports`, `GET /v1/export-tasks`, `GET /v1/export-tasks/{id}` | Same body as `/v1/export`; list and read take no query | Durable multi-page task, or task progress |
| `POST /v1/export-tasks/{id}/resume` | Empty request | Advances the named task by one page from its recorded cursor |
| `GET /v1/deliveries`, `GET /v1/deliveries/{target}/checkpoint` | Optional `target` on list | Confirmed pages or latest confirmed cursor for target |
| `GET /v1/sources/{source}` | Optional `generation`, commit cursor `after`, and `limit` | Source progress and original v1 batch locations |
| `GET /v1/deliveries/{target}/reconcile` | Optional page ID `after` and `limit` | Compares locally confirmed pages with receiver readback |
| `GET /v1/status`, `GET /v1/archive/{generation}` | No query parameters | Source watermarks or raw decoded transaction and file offset |

The receiver implements `POST /v1/pages`, `GET /v1/pages`, and `GET /v1/pages/{id}`. Its receipt identifies the exact payload. Retransmitting the same page ID returns the original receipt. The collector accepts configured target names. Keep the same generation and filters and use the prior `next` field to continue a fixed read.

A request with a `taskId` becomes a durable export task. The first call pins the target, filters, page limit and the current generation as a fixed cut, and records progress in the archive. Every later call with that identity, or `POST /v1/export-tasks/{id}/resume` after a restart, continues from the recorded cursor using those original fields; traces committed after the task began belong only to a newly started task. A step ends at one confirmed page. Before a page is transmitted its identity is written as in flight, so a restart can recover the window between the receiver's durable accept and the local confirmation: a page the destination can read back with its verifiable original receipt is confirmed by recording that receipt rather than resending. Only a destination that explicitly reports the page absent (404 or an `absent` readback status) permits a resend; an unverifiable or mismatched receipt holds the task at its current position. Omit `taskId` to keep the stateless single-step delivery.

A span carries a lower-case nonzero 16-byte trace ID, nonzero 8-byte span ID, optional parent ID, service, operation, source, clock, interval and status. The OTLP subset supports resource `service.name`, optional `spanfoundry.clock`, scope envelopes, completed spans and scalar attributes. Time fields in OTLP are decimal strings. Native spans use `startUnixNano`, `endUnixNano`, `traceId`, `spanId`, `parentSpanId`, `name`, `service`, `source`, `clock`, `status` and optional string `attributes`. Queries use half-open windows over the earliest member start. Clocks within a domain can be compared for local interval overlap. Cross-domain path edges carry an uncertainty marker. Exported path IDs are computed on the shipped projection using inclusive durations.

The default policy keeps all traces. An activated policy selects the first matching rule, followed by the default deterministic rate. A rule accepts `name`, optional `service`, `requireError`, `onlyComplete`, `minDurationNanos`, and `keep`. A published v1 decision reopens with its original keep bit and unknown rationale.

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

Each segment starts with `SPNFV1\r\n`. Each frame has a big-endian body length and CRC32C, followed by the original JSON transaction. One batch frame includes the original per-source batch and all revisions published by that batch. Other frames record policy changes, seals, and confirmed deliveries. A writable reopen truncates an incomplete final frame and a read-only verify reports it. Complete bad-checksum records fail reopen. The local collector assumes a trusted network or a separately configured authenticating proxy.

For a disposable archive, `serve` accepts a deterministic fault selected by `-fault-kind`, `-fault-generation`, `-fault-stage before-append|before-sync|after-sync`, and `-fault-mode error|exit`. Error mode before sync rolls back the append. Error mode after sync reports the committed generation. Exit mode stops with code 86 at the selected point, useful at `after-sync` for process-level reopen validation. A crash before a sync has platform-dependent physical persistence.
