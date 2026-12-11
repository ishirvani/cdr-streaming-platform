"""Shared assert helper: keep PASS prints for screenshots, fail with exit 1."""

from __future__ import annotations


def check(label: str, cond: bool, detail: str = "") -> None:
    print(f"{label}: {cond}" + (f" ({detail})" if detail else ""))
    if not cond:
        raise SystemExit(1)


def expect_eq(label: str, actual, expected) -> None:
    check(label, actual == expected, f"actual={actual} expected={expected}")


def expect_gt(label: str, actual, threshold: int = 0) -> None:
    check(label, actual > threshold, f"actual={actual} > {threshold}")
