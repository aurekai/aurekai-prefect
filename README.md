<p align="center">
  <img src="https://raw.githubusercontent.com/aurekai/aurekai/main/assets/aurekai-logo.svg" alt="Aurekai" width="520" />
</p>

# `aurekai-prefect` · v0.8.0-alpha.5

Official Prefect integration for Aurekai — capability-native flows, 7 typed Blocks, Prefect Artifacts for proof/brief/invoice, Events for every Akai binary, and Automations for queue depth and proof failures.

## Flows

| Flow | Description |
|---|---|
| `audio_to_deliverable_flow` | Intake → transcribe → clean → brief → pack → proof |
| `call_to_invoice_flow` | Call → transcribe → brief → proof → meter → invoice → outreach |
| `model_memory_build_flow` | FPQ compress → roundtrip → FPQx align → SLI → proof |
| `semantic_cache_bench_flow` | Semantic cache hit rate / latency benchmark |
| `wire_report_flow` | PCAP ingest → probe → report → proof |
| `reasoning_branch_proof_flow` | Reason start → branch → diff → proof |
| `release_gate_flow` | Doctor → manifest verify → release gate → proof |

All flows emit Prefect Artifacts (Markdown summaries with proof URIs) and Prefect Events on every Akai binary completion.

## Blocks

| Block | Description |
|---|---|
| `AurekaiRuntimeBlock` | Runtime binary, version, doctor, capabilities |
| `AurekaiModelMemoryBlock` | FPQ compress, FPQx align, SLI — with HF token |
| `AurekaiProofStoreBlock` | Proof bundle, export, lineage |
| `AurekaiCommerceBlock` | Meter record, invoice generation |
| `AurekaiWireBlock` | PCAP ingest, wire report, tel sim-call |
| `AurekaiHuggingFaceBlock` | HF token-backed model pulls |
| `AurekaiProviderKeysBlock` | LLM provider API keys (OpenAI, Anthropic, Gemini, Groq) |

## Host-native features used

- **Prefect Artifacts** — Markdown summaries with proof URIs after every flow
- **Prefect Events** — emitted on every `akai` binary completion; used by Automations
- **Prefect Variables** — `aurekai_sae_alpha`, `aurekai_fpq_bits`, `aurekai_cache_threshold`
- **Automations** — trigger flows on `queue.depth > N` or `proof.failure` events
- **Work Pools** — infra overrides based on AkaiTier (GPU pool for FPQ, audio pool for transcription)
- **Concurrency Limits** — FPQ compression concurrency control
- **Deployments** — schedules + event-triggered deployments

## Quick Start

```bash
pip install prefect
pip install -r requirements.txt

# Register blocks
python -c "from aurekai_blocks import *; AurekaiRuntimeBlock.register_type_and_schema()"

# Run a flow
python -c "from aurekai_flows import release_gate_flow; release_gate_flow(version='0.8.0-alpha.5')"

# Or via Prefect server
prefect server start
prefect deploy flows/aurekai_flows.py:release_gate_flow
```

## Layout

```
flows/
  aurekai_blocks.py   7 Prefect Blocks (runtime, model, proof, commerce, wire, HF, providers)
  aurekai_flows.py    7 production flows across all capability families
```


Aurekai integration surface for Prefect.

Status: active
Type: workflow

## Core Template Set

- doctor-deep
- manifest-verify
- model-memory-pack
- sae-audit
- semantic-cache-bench
- proof-bundle-export
- release-gate

## Canonical References

- Platform: https://github.com/aurekai/aurekai
- Native runtime: https://github.com/aurekai/native-runtime
- Integration registry: https://github.com/aurekai/aurekai/blob/main/registry/integrations.json
- Ecosystem map: https://github.com/aurekai/aurekai/blob/main/ECOSYSTEM_NAMES.md
