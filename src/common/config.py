"""Load the pipeline config. Kept tiny and dependency-light so tasks and tests
share exactly one source of truth for zones, PII policy, and quality thresholds."""
from __future__ import annotations

import functools
import pathlib

import yaml

_CONFIG_PATH = pathlib.Path(__file__).resolve().parents[2] / "config" / "pipeline_config.yaml"


@functools.lru_cache(maxsize=1)
def load_config(path: str | None = None) -> dict:
    p = pathlib.Path(path) if path else _CONFIG_PATH
    with open(p) as f:
        return yaml.safe_load(f)
