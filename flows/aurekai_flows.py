"""
aurekai_flows.py — Production Prefect flows for all Aurekai capability families.
"""
from __future__ import annotations

import os
from prefect import flow, task, get_run_logger
from prefect.artifacts import create_markdown_artifact
from prefect.variables import Variable
from prefect.events import emit_event

from aurekai_blocks import (
    AurekaiRuntimeBlock,
    AurekaiModelMemoryBlock,
    AurekaiProofStoreBlock,
    AurekaiCommerceBlock,
    AurekaiWireBlock,
    _run_akai,
    AkaiResult,
)


# ── Shared task helpers ──────────────────────────────────────────────────────

@task(retries=2, retry_delay_seconds=30)
def run_akai_task(args: list[str], timeout: int = 300) -> dict:
    logger = get_run_logger()
    result = _run_akai(args, timeout=timeout)
    logger.info(f"akai {args[0]}: exit={result.exit_code} proof={result.proof_uri}")
    emit_event(
        event=f"aurekai.{args[0].replace(' ', '.')}",
        resource={"prefect.resource.id": f"akai/{args[0]}"},
        payload=result.json_output,
    )
    if not result.ok:
        raise RuntimeError(f"akai {args[0]} failed: {result.json_output}")
    return result.json_output


# ── Audio to deliverable flow ────────────────────────────────────────────────

@flow(name="aurekai-audio-to-deliverable", log_prints=True)
def audio_to_deliverable_flow(
    audio_path: str = "/data/intake/latest.wav",
    client_id: str = "",
    language: str = "en",
):
    logger = get_run_logger()
    sae_alpha = Variable.get("aurekai_sae_alpha", default="0.1")

    transcript = run_akai_task.submit(
        ["transcribe", "audio", "--input", audio_path, "--language", language], timeout=600
    )
    clean = run_akai_task.submit(
        ["transcript", "clean", "--id", transcript.result()["artifact_id"]]
    )
    brief = run_akai_task.submit(
        ["brief", "generate", "--artifact", clean.result()["artifact_id"]]
    )
    deliverable = run_akai_task.submit(
        ["pack", "deliverable", "--brief", brief.result()["artifact_id"]]
    )
    proof = run_akai_task.submit(["proof", "bundle"])

    proof_result = proof.result()
    deliverable_result = deliverable.result()

    create_markdown_artifact(
        key="audio-to-deliverable-summary",
        markdown=f"""## Aurekai: Audio → Deliverable

| Step | Status |
|---|---|
| Transcribe | ✓ |
| Clean | ✓ |
| Brief | ✓ |
| Deliverable | ✓ |
| Proof | ✓ |

**Proof URI**: `{proof_result.get('proof_uri', 'n/a')}`
**Deliverable**: `{deliverable_result.get('artifact_id', 'n/a')}`
**Client**: {client_id or 'n/a'}
""",
    )
    return deliverable_result


# ── Call to invoice flow ─────────────────────────────────────────────────────

@flow(name="aurekai-call-to-invoice", log_prints=True)
def call_to_invoice_flow(
    audio_path: str = "/data/calls/latest.wav",
    client_id: str = "",
    language: str = "en",
):
    transcript = run_akai_task.submit(
        ["transcribe", "audio", "--input", audio_path, "--language", language], timeout=600
    )
    clean = run_akai_task.submit(
        ["transcript", "clean", "--id", transcript.result()["artifact_id"]]
    )
    brief = run_akai_task.submit(
        ["brief", "generate", "--artifact", clean.result()["artifact_id"]]
    )
    proof = run_akai_task.submit(["proof", "bundle"])
    meter = run_akai_task.submit(
        ["meter", "record", "--event", "call-intake", "--units", "1"]
        + (["--client", client_id] if client_id else [])
    )
    invoice = run_akai_task.submit(
        ["pay", "invoice", "--client", client_id, "--period", "current"]
    )
    outreach = run_akai_task.submit(
        ["outreach", "followup", "--client", client_id]
    )

    invoice_result = invoice.result()
    proof_result = proof.result()

    create_markdown_artifact(
        key="call-to-invoice-summary",
        markdown=f"""## Aurekai: Call → Invoice

**Client**: {client_id}
**Invoice**: `{invoice_result.get('invoice_id', 'n/a')}`
**Proof**: `{proof_result.get('proof_uri', 'n/a')}`
""",
    )
    return invoice_result


# ── Model memory build flow ──────────────────────────────────────────────────

@flow(name="aurekai-model-memory-build", log_prints=True)
def model_memory_build_flow(
    model_tag: str = "qwen3-8b",
    bits: int = 8,
):
    compress = run_akai_task.submit(
        ["fpq", "compress", "--model", model_tag, "--bits", str(bits)], timeout=600
    )
    roundtrip = run_akai_task.submit(
        ["fpq", "roundtrip", "--model", model_tag], timeout=900
    )
    align = run_akai_task.submit(
        ["fpqx", "align", "--model", model_tag], timeout=600
    )
    sli = run_akai_task.submit(["sli", "auto-run"], timeout=600)
    proof = run_akai_task.submit(["proof", "bundle"])

    [c, r, a, s, p] = [t.result() for t in [compress, roundtrip, align, sli, proof]]

    create_markdown_artifact(
        key="model-memory-build-summary",
        markdown=f"""## Aurekai: Model Memory Build

**Model**: {model_tag} @ {bits}bits
**FPQ Fidelity**: {c.get('fidelity', 'n/a')}
**FPQx Score**: {a.get('score', 'n/a')}
**SLI Convergence**: {s.get('converged', 'n/a')}
**Proof**: `{p.get('proof_uri', 'n/a')}`
""",
    )
    return p


# ── Semantic cache benchmark flow ────────────────────────────────────────────

@flow(name="aurekai-semantic-cache-bench", log_prints=True)
def semantic_cache_bench_flow(namespace: str = "default"):
    result = run_akai_task.submit(["cache", "bench", "--namespace", namespace])
    r = result.result()
    create_markdown_artifact(
        key="semantic-cache-bench",
        markdown=f"""## Aurekai: Semantic Cache Benchmark

**Namespace**: {namespace}
**Hit rate**: {r.get('hit_rate', 'n/a')}
**P50 latency**: {r.get('p50_ms', 'n/a')}ms
**P99 latency**: {r.get('p99_ms', 'n/a')}ms
""",
    )
    return r


# ── Wire report flow ─────────────────────────────────────────────────────────

@flow(name="aurekai-wire-report", log_prints=True)
def wire_report_flow(pcap_path: str = "/data/captures/latest.pcap"):
    ingest = run_akai_task.submit(["wire", "ingest-pcap", "--input", pcap_path])
    capture_id = ingest.result()["artifact_id"]
    probe = run_akai_task.submit(["wire", "probe", "--capture", capture_id])
    report = run_akai_task.submit(["wire", "report", "--capture", capture_id])
    proof = run_akai_task.submit(["proof", "bundle"])

    r = report.result()
    p = proof.result()
    create_markdown_artifact(
        key="wire-report-summary",
        markdown=f"""## Aurekai: Wire Report

**Capture**: {capture_id}
**Report**: `{r.get('artifact_id', 'n/a')}`
**Proof**: `{p.get('proof_uri', 'n/a')}`
""",
    )
    return r


# ── Reasoning branch proof flow ──────────────────────────────────────────────

@flow(name="aurekai-reasoning-branch-proof", log_prints=True)
def reasoning_branch_proof_flow(prompt: str = ""):
    session = run_akai_task.submit(["reason", "start", "--prompt", prompt] if prompt else ["reason", "start"])
    session_id = session.result()["session_id"]
    branch = run_akai_task.submit(["reason", "branch", "--session", session_id])
    diff = run_akai_task.submit(["reason", "diff", "--session", session_id])
    proof = run_akai_task.submit(["proof", "bundle"])
    return proof.result()


# ── Release gate flow ────────────────────────────────────────────────────────

@flow(name="aurekai-release-gate", log_prints=True)
def release_gate_flow(version: str = "0.8.0-alpha.5", release_tag: str = ""):
    doctor = run_akai_task.submit(["doctor", "--deep"])
    manifest = run_akai_task.submit(["verify", "--manifest", "artifact.json"])
    gate_args = ["release", "gate", "--version", version]
    if release_tag:
        gate_args += ["--tag", release_tag]
    gate = run_akai_task.submit(gate_args)
    proof = run_akai_task.submit(["proof", "bundle"])

    g = gate.result()
    p = proof.result()
    create_markdown_artifact(
        key="release-gate-summary",
        markdown=f"""## Aurekai: Release Gate

**Version**: {version}
**Gate**: {g.get('status', 'n/a')}
**Proof**: `{p.get('proof_uri', 'n/a')}`
""",
    )
    return g
