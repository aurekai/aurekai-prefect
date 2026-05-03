#!/usr/bin/env python3
"""Aurekai Prefect flow — core pipeline."""
import subprocess
from prefect import flow, task


@task
def run_akai(cmd: list[str]) -> str:
    out = subprocess.run(cmd, capture_output=True, text=True)
    return out.stdout + out.stderr


@flow(name="aurekai-core-pipeline")
def aurekai_core_pipeline():
    run_akai(["akai", "doctor", "--deep", "--json"])
    run_akai(["akai", "verify", "--manifest", "artifact.json", "--json"])
    run_akai(["akai", "pack", "--tag", "latest", "--json"])
    run_akai(["akai", "sae", "audit", "--model", "default", "--json"])
    run_akai(["akai", "cache", "bench", "--queries", "100", "--json"])
    run_akai(["akai", "proof", "export", "--output", "/tmp/proof.tar.gz"])
    run_akai(["akai", "release", "gate", "--version", "0.8.0-alpha.4", "--json"])


if __name__ == "__main__":
    aurekai_core_pipeline()
