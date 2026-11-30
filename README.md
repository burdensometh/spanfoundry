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
| `POST /v1/export` | Target name, `limit`, optional `generation`, `after`, `service`, `window` | Page, destination receipt, and commit generation |
| `GET /v1/deliveries`, `GET /v1/deliveries/{target}/checkpoint` | Optional `target` on list | Confirmed pages or latest confirmed cursor for target |
| `GET /v1/deliveries/{target}/watermark` | Optional `target` in path only | Segment watermark for target, or `installed: false` |
| `POST /v1/deliveries/{target}/watermark` | `target`, fixed-read `generation`, original `after`, optional `service` and `window` | Converted segment watermark, commit generation, and whether a switch was made |
| `GET /v1/sources/{source}` | Optional `generation`, commit cursor `after`, and `limit` | Source progress and original v1 batch locations |
| `GET /v1/deliveries/{target}/reconcile` | Optional page ID `after` and `limit` | Compares locally confirmed pages with receiver readback |
| `GET /v1/status`, `GET /v1/archive/{generation}` | No query parameters | Source watermarks or raw decoded transaction and file offset |

The receiver implements `POST /v1/pages`, `GET /v1/pages`, and `GET /v1/pages/{id}`. Its receipt identifies the exact payload. Retransmitting the same page ID returns the original receipt. The collector accepts configured target names. Keep the same generation and filters and use the prior `next` field to continue a fixed read.

A delivery target can move from v1's single global cursor to a segment watermark. `POST /v1/deliveries/{target}/watermark` takes the caller's original query conditions — the fixed-read `generation`, the v1 `after` cursor, and optional `service` and `window` — and converts the confirmed prefix into one position per archive segment, preserving v1's lexical trace-ID order. The conversion is verifiable: the confirmed pages must be the leading slice of the deliverable stream those conditions select at that generation, or the request fails with `watermark_mismatch` and nothing is installed. A v1 cursor that stops in the middle of a segment records only the confirmed position for that segment, not the segment end. Repeating the switch with the same conditions returns the installed watermark without writing; a different original cursor fails with `conflict`. After the switch, export requests keep the same generation and filters and pass the watermark's `next` as `after`. The advance is committed in the same transaction as the delivery receipt, so reopening the archive continues from the segment positions even after an interrupted conversion, whose original receipts and page identities remain readable.

A span carries a lower-case nonzero 16-byte trace ID, nonzero 8-byte span ID, optional parent ID, service, operation, source, clock, interval and status. The OTLP subset supports resource `service.name`, optional `spanfoundry.clock`, scope envelopes, completed spans and scalar attributes. Time fields in OTLP are decimal strings. Native spans use `startUnixNano`, `endUnixNano`, `traceId`, `spanId`, `parentSpanId`, `name`, `service`, `source`, `clock`, `status` and optional string `attributes`. Queries use half-open windows over the earliest member start. Clocks within a domain can be compared for local interval overlap. Cross-domain path edges carry an uncertainty marker. Exported path IDs are computed on the shipped projection using inclusive durations.

The default policy keeps all traces. An activated policy selects the first matching rule, followed by the default deterministic rate. A rule accepts `name`, optional `service`, `requireError`, `onlyComplete`, `minDurationNanos`, and `keep`. A published v1 decision reopens with its original keep bit and unknown rationale.

## Archive and checks

After stopping the collector, inspect its archive:

```sh
bin/spanfoundry archive status -data var/archive
bin/spanfoundry archive verify -data var/archive
bin/spanfoundry archive record -data var/archive -generation 1
bin/spanfoundry archive trace -data var/archive -trace TRACE_ID
bin/spanfoundry archive watermark -data var/archive -target local
go test ./...
go test ./query -run '^$' -bench 'Benchmark(HighFanoutPath|LateParentMerge|LongHistoryWindow)$' -benchtime=3x -benchmem
```

Each segment starts with `SPNFV1\r\n`. Each frame has a big-endian body length and CRC32C, followed by the original JSON transaction. One batch frame includes the original per-source batch and all revisions published by that batch. Other frames record policy changes, seals, confirmed deliveries, and the segment-watermark switch and its advances. A writable reopen truncates an incomplete final frame and a read-only verify reports it. Complete bad-checksum records fail reopen. A watermark switch is re-verified on replay and audit against the confirmed pages, and an advance must carry the consecutive deliverable traces from the installed position. The local collector assumes a trusted network or a separately configured authenticating proxy.

For a disposable archive, `serve` accepts a deterministic fault selected by `-fault-kind`, `-fault-generation`, `-fault-stage before-append|before-sync|after-sync`, and `-fault-mode error|exit`. Error mode before sync rolls back the append. Error mode after sync reports the committed generation. Exit mode stops with code 86 at the selected point, useful at `after-sync` for process-level reopen validation. A crash before a sync has platform-dependent physical persistence.
