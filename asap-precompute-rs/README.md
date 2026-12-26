# asap-precompute-rs

`asap-precompute-rs` is ASAP's host-neutral edge precompute runtime.
It owns the windowing logic for the Rust edge runtime, and — under the
`otap-engine` feature — the OTAP Dataflow processor and its native
`OtapPdata` codec.

A host translates its native event into an `Observation`, hands it to a
`Precompute`, and translates each emitted `StateEnvelope` back to its
own format. A sketch envelope's payload is the sketch's state as the
self-describing ASAPv1 envelope from `asap_sketchlib`: an `asap_sketches`
window's full state, or a collector view's full or delta (its state
sequence says which).

## Module map

### Host-neutral runtime

| Rust module | Responsibility |
| --- | --- |
| `observation` | Input event model (`Observation`, `ObservationValue`). |
| `envelope` | Output model (`StateEnvelope`, `SketchType`). |
| `precompute` | Core runtime: `observe` / `tick` / `drain` / `update_config`. |
| `window` | Tumbling-window state and rotation. |
| `kll_windows` | Retained KLL panes and sliding-window estimates. |
| `matchers` | Label matching / series-key construction. |
| `config` | `PrecomputeConfig`, `SketchParams`, `WindowSpec`. |
| `sketches/*` | Sketch wrappers over `asap_sketchlib` (DDSketch, KLL, HLL, CountSketch, Count-Min, Count-Min with heap). |

### OTAP Dataflow integration (`src/otap/`)

| Rust module | Responsibility |
| --- | --- |
| `otap::config` | `PluginConfig` + `resolve()` — `sketch_type` dispatch. |
| `otap::schema` | `sketch.*` carrier attribute keys. |
| `otap::codec` | `StateEnvelope` ↔ `OtapPdata` (`otap-engine`). |
| `otap::processor` | The `urn:asap:processor:asap_sketches` processor (`otap-engine`). |
| `otap::views_file` | Loads and checks `collector-views.json`, the collector views of an installed ASAPQuery planner plan (`otap-engine`). |
| `otap::view_executor` | Builds the collector views' states on ASAPQuery's executor (`asap-executor`), one ingestion run per open window (`otap-engine`). |
| `otap::collector_views` | The `urn:asap:processor:collector_views` processor: a `collector-views.json`'s view states, as OTLP (`otap-engine`). |
| `otap::raw_forward` | The `urn:asap:processor:raw_forward` processor: the raw path minus metrics only collector views read (`otap-engine`). |

## Dependency

[`asap_sketchlib`](https://github.com/ProjectASAP/asap_sketchlib) is a
public dependency.

## Validation

```sh
cargo fmt --check
cargo clippy --all-targets --features otap-engine,stream-benchmark -- -D warnings
cargo test --features otap-engine,stream-benchmark
```

The default build compiles the row-oriented runtime only (no
Arrow/Tokio). The test suite covers the runtime, the OTAP codec, and the
real dataflow processor (`tests/otap_pipeline_e2e.rs`).
