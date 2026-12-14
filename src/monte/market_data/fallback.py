"""Tier B per-segment Tardis fallback helpers for research prefetch and validation."""
from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Callable
import subprocess

from monte.market_data.sync import FetchPlan, ObjectStore

TOKYO_TARDIS_FALLBACK_VENUES: frozenset[str] = frozenset(
    {
        "BINANCE",
        "BITGET",
        "BYBIT",
        "GATE",
        "HYPERLIQUID",
        "LIGHTER",
        "OKX",
        "UPBIT",
    }
)

PRIMARY_ROTATION_TOLERANCE_NS = 5 * 1_000_000_000
MIN_EDGE_FALLBACK_GAP_NS = 1_000_000_000
DAY_NS = 24 * 60 * 60 * 1_000_000_000

Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]


def validate_fallback_colos(
    colo: str,
    fallback_colos: Sequence[str] | None,
) -> tuple[str, ...]:
    """Validate ordered fallback colos against primary `colo`.

    Currently only ``trds`` is supported, and only when primary ``colo`` is
    ``"tok"`` (so Tardis's Tokyo collectors match live Tokyo capture latency).
    """
    if not fallback_colos:
        return ()
    seen: list[str] = []
    for raw in fallback_colos:
        fc = str(raw).strip()
        if not fc:
            continue
        if fc != "trds":
            raise ValueError(f"unsupported fallback colo {fc!r}; only 'trds' is supported")
        if colo != "tok":
            raise ValueError(
                f"fallback colo 'trds' is only allowed when primary colo is 'tok' (got {colo!r})"
            )
        if fc not in seen:
            seen.append(fc)
    return tuple(seen)


def allows_tardis_fallback(instrument: str) -> bool:
    """True when `instrument`'s venue is a Tokyo-native venue eligible for `trds` fallback."""
    if "." not in instrument:
        return False
    venue = instrument.split(".", 1)[0].upper()
    return venue in TOKYO_TARDIS_FALLBACK_VENUES


def format_utc_iso(ts_ns: int) -> str:
    dt = datetime.fromtimestamp(ts_ns / 1_000_000_000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def missing_tardis_backfill_message(
    instrument: str,
    start_ns: int,
    end_ns: int,
    market_data_root: str | Path,
) -> str:
    """Return an actionable archive-only message explaining how to backfill `trds`."""
    start_iso = format_utc_iso(start_ns)
    end_iso = format_utc_iso(end_ns)
    return (
        f"no primary or Tardis fallback archive covers {instrument} for {start_iso}..={end_iso}.\n"
        f"Fallback is archive-only (it does not call the Tardis API during prefetch or replay).\n"
        f"To populate the trds archive, run:\n"
        f"  MARKET_DATA_RECORDED_INSTRUMENTS=<tardis-instruments.json> \\\n"
        f"  PYTHONPATH=src python3 scripts/market_data/backfill.py run \\\n"
        f"    --exchange tardis \\\n"
        f"    --start {start_iso} \\\n"
        f"    --end {end_iso} \\\n"
        f"    --market-data-root {market_data_root}"
    )


def _utc_dates_for_range(start_ns: int, end_ns: int) -> list[str]:
    if start_ns >= end_ns:
        return []
    day = (start_ns // DAY_NS) * DAY_NS
    out: list[str] = []
    while day < end_ns:
        dt = datetime.fromtimestamp(day / 1_000_000_000, tz=timezone.utc)
        out.append(dt.strftime("%Y-%m-%d"))
        day += DAY_NS
    return out


def find_catalog_gaps(
    catalog_root: str | Path,
    instrument: str,
    start_ns: int,
    end_ns: int,
    *,
    channel: str = "default",
) -> list[tuple[int, int]]:
    """Return uncovered `(gap_start_ns, gap_end_ns)` intervals in `[start_ns, end_ns)`.

    Reads local catalog `manifest.json` files for `instrument` under
    `catalog_root` and bridges normal live rotation jitter (< 5 s).
    """
    if start_ns >= end_ns:
        return []
    if "." not in instrument:
        return [(start_ns, end_ns)]
    exchange, symbol = instrument.split(".", 1)
    root = Path(catalog_root)
    intervals: list[tuple[int, int]] = []
    for date_str in _utc_dates_for_range(start_ns, end_ns):
        manifest_path = root / exchange / symbol / channel / date_str / "manifest.json"
        if not manifest_path.is_file():
            continue
        try:
            manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        for seg in manifest.get("segments", ()):
            s = seg.get("start_ns")
            if not isinstance(s, int):
                continue
            e = seg.get("end_ns")
            seg_end = e if isinstance(e, int) else end_ns
            clamped_s = max(s, start_ns)
            clamped_e = min(seg_end, end_ns)
            if clamped_s < clamped_e:
                intervals.append((clamped_s, clamped_e))

    if not intervals:
        return [(start_ns, end_ns)]

    intervals.sort()
    merged: list[list[int]] = []
    for s, e in intervals:
        if merged and s <= merged[-1][1] + PRIMARY_ROTATION_TOLERANCE_NS:
            if e > merged[-1][1]:
                merged[-1][1] = e
        else:
            merged.append([s, e])

    if merged[0][0] - start_ns < MIN_EDGE_FALLBACK_GAP_NS:
        merged[0][0] = start_ns
    if end_ns - merged[-1][1] < MIN_EDGE_FALLBACK_GAP_NS:
        merged[-1][1] = end_ns

    gaps: list[tuple[int, int]] = []
    cursor = start_ns
    for s, e in merged:
        if cursor < s:
            gaps.append((cursor, s))
        cursor = max(cursor, e)
    if cursor < end_ns:
        gaps.append((cursor, end_ns))
    return gaps


def prefetch_tardis_gaps(
    *,
    instruments: Sequence[str],
    start_ns: int,
    end_ns: int,
    primary_catalog_root: str | Path,
    fallback_market_data_root: str | Path,
    fallback_catalog_root: str | Path,
    fallback_store: ObjectStore,
    channel: str = "default",
    execute: bool = True,
    refresh_manifest: bool = False,
    rclone_bin: str = "rclone",
    runner: Runner | None = None,
) -> tuple[list[FetchPlan], list[str]]:
    """Prefetch `trds` segments only for uncovered primary gaps on Tokyo-native venues.

    Returns `(plans, missing_messages)` where `missing_messages` lists actionable
    archive-only backfill instructions for any gap that `trds` also does not cover.
    """
    from monte.signal_sampling.cloud_prefetch import prefetch_market_data

    plans: list[FetchPlan] = []
    missing_messages: list[str] = []
    for instrument in instruments:
        if not allows_tardis_fallback(instrument):
            continue
        gaps = find_catalog_gaps(
            primary_catalog_root,
            instrument,
            start_ns,
            end_ns,
            channel=channel,
        )
        for gap_start, gap_end in gaps:
            gap_plans = prefetch_market_data(
                instruments=[instrument],
                start=gap_start,
                end=gap_end,
                market_data_root=fallback_market_data_root,
                catalog_root=fallback_catalog_root,
                store=fallback_store,
                channel=channel,
                execute=execute,
                refresh_manifest=refresh_manifest,
                rclone_bin=rclone_bin,
                runner=runner,
                segment_window_start=gap_start,
                segment_window_end=gap_end,
            )
            plans.extend(gap_plans)
            if execute:
                remaining = find_catalog_gaps(
                    fallback_catalog_root,
                    instrument,
                    gap_start,
                    gap_end,
                    channel=channel,
                )
                for rem_start, rem_end in remaining:
                    missing_messages.append(
                        missing_tardis_backfill_message(
                            instrument,
                            rem_start,
                            rem_end,
                            fallback_market_data_root,
                        )
                    )
    return plans, missing_messages
