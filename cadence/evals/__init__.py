"""Regression tests for pipelines: replay golden runs against new versions."""

from cadence.evals.golden import Golden, GoldenDir, record
from cadence.evals.replay import Evaluation, accept
from cadence.evals.report import evaluate, summarize, to_markdown

__all__ = [
    "Evaluation",
    "Golden",
    "GoldenDir",
    "accept",
    "evaluate",
    "record",
    "summarize",
    "to_markdown",
]
