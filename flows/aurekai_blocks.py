"""
aurekai_blocks.py — Prefect Blocks for Aurekai capability families.
"""
from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass, field
from typing import Any

from prefect.blocks.core import Block
from pydantic import Field, SecretStr


@dataclass
class AkaiResult:
    operator: str
    exit_code: int
    json_output: dict[str, Any] = field(default_factory=dict)
    proof_uri: str = ""
    artifact_id: str = ""

    @property
    def ok(self) -> bool:
        return self.exit_code == 0


def _run_akai(args: list[str], timeout: int = 300, env: dict | None = None) -> AkaiResult:
    import os
    full_env = {**os.environ, **(env or {})}
    result = subprocess.run(
        ["akai", *args, "--json"],
        capture_output=True, text=True, timeout=timeout, env=full_env
    )
    try:
        parsed = json.loads(result.stdout or "{}")
    except json.JSONDecodeError:
        parsed = {"raw": result.stdout, "error": result.stderr}
    return AkaiResult(
        operator=args[0] if args else "unknown",
        exit_code=result.returncode,
        json_output=parsed,
        proof_uri=parsed.get("proof_uri", ""),
        artifact_id=parsed.get("artifact_id", ""),
    )


class AurekaiRuntimeBlock(Block):
    """Connection and config for the Akai runtime binary."""
    _block_type_name = "Aurekai Runtime"
    _logo_url = "https://raw.githubusercontent.com/aurekai/aurekai/main/assets/aurekai-logo.svg"

    version: str = Field(default="0.8.0-alpha.5", description="Aurekai runtime version")
    binary: str = Field(default="akai", description="Path to akai binary")

    def doctor(self, deep: bool = True) -> AkaiResult:
        args = ["doctor", "--deep"] if deep else ["doctor"]
        return _run_akai(args)

    def capabilities(self) -> AkaiResult:
        return _run_akai(["runtime", "capabilities"])

    def status(self) -> AkaiResult:
        return _run_akai(["status"])


class AurekaiModelMemoryBlock(Block):
    """Config for FPQ/FPQx model memory operations."""
    _block_type_name = "Aurekai Model Memory"

    default_model: str = Field(default="qwen3-8b")
    default_bits: int = Field(default=8)
    hf_token: SecretStr = Field(default=SecretStr(""))

    def fpq_compress(self, model: str | None = None, bits: int | None = None) -> AkaiResult:
        m = model or self.default_model
        b = bits or self.default_bits
        env = {"HF_TOKEN": self.hf_token.get_secret_value()} if self.hf_token else None
        return _run_akai(["fpq", "compress", "--model", m, "--bits", str(b)], timeout=600, env=env)

    def fpqx_align(self, model: str | None = None) -> AkaiResult:
        m = model or self.default_model
        return _run_akai(["fpqx", "align", "--model", m], timeout=600)

    def sli_auto_run(self) -> AkaiResult:
        return _run_akai(["sli", "auto-run"], timeout=600)


class AurekaiProofStoreBlock(Block):
    """Config for proof bundle storage and retrieval."""
    _block_type_name = "Aurekai Proof Store"

    store_path: str = Field(default=".aurekai/proofs")

    def bundle(self, run_id: str) -> AkaiResult:
        return _run_akai(["proof", "bundle", "--run-id", run_id])

    def export(self, proof_id: str) -> AkaiResult:
        return _run_akai(["proof", "export", "--id", proof_id])

    def lineage(self, artifact_id: str) -> AkaiResult:
        return _run_akai(["graph", "lineage", "--artifact", artifact_id])


class AurekaiCommerceBlock(Block):
    """Config for Aurekai commerce / billing operations."""
    _block_type_name = "Aurekai Commerce"

    default_client_id: str = Field(default="")
    api_key: SecretStr = Field(default=SecretStr(""))

    def meter(self, event: str, units: float = 1.0, client_id: str = "") -> AkaiResult:
        cid = client_id or self.default_client_id
        args = ["meter", "record", "--event", event, "--units", str(units)]
        if cid:
            args += ["--client", cid]
        return _run_akai(args)

    def invoice(self, client_id: str = "", period: str = "current") -> AkaiResult:
        cid = client_id or self.default_client_id
        return _run_akai(["pay", "invoice", "--client", cid, "--period", period])


class AurekaiWireBlock(Block):
    """Config for wire/telephony capture operations."""
    _block_type_name = "Aurekai Wire"

    freeswitch_host: str = Field(default="localhost")
    freeswitch_port: int = Field(default=8021)

    def ingest_pcap(self, pcap_path: str) -> AkaiResult:
        return _run_akai(["wire", "ingest-pcap", "--input", pcap_path])

    def report(self, capture_id: str) -> AkaiResult:
        return _run_akai(["wire", "report", "--capture", capture_id])

    def sim_call(self, target: str) -> AkaiResult:
        return _run_akai(["tel", "sim-call", "--target", target])


class AurekaiHuggingFaceBlock(Block):
    """HuggingFace credentials for model pulls."""
    _block_type_name = "Aurekai HuggingFace"
    token: SecretStr = Field(default=SecretStr(""))
    model_cache_dir: str = Field(default="~/.cache/huggingface")

    def pull(self, model_tag: str) -> AkaiResult:
        env = {"HF_TOKEN": self.token.get_secret_value()}
        return _run_akai(["model", "pull", "--model", model_tag], env=env, timeout=600)


class AurekaiProviderKeysBlock(Block):
    """LLM provider API keys for Aurekai proxy/routing."""
    _block_type_name = "Aurekai Provider Keys"
    openai_key: SecretStr = Field(default=SecretStr(""))
    anthropic_key: SecretStr = Field(default=SecretStr(""))
    gemini_key: SecretStr = Field(default=SecretStr(""))
    groq_key: SecretStr = Field(default=SecretStr(""))
