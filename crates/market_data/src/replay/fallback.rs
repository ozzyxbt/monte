//! Per-segment (`Tier B`) Tardis fallback planning and provenance tracking.
//!
//! When a primary `tok` archive has missing segments (or no archive at all) for
//! a Tokyo-native venue, [`plan_replay_spans`] splits `[start_ns, end_ns)` into
//! contiguous [`ReplaySourceSpan`]s backed by primary segments wherever they
//! exist and by `trds` Tardis segments across the uncovered gaps.

use super::recorded_markets::market_dir_name;
use super::tardis::find_tardis_market_dir;
use crate::avro_files::{discover_avro_files, parse_avro_file_name};
use anyhow::{Context, Result, bail};
use chrono::{DateTime, SecondsFormat};
use monte_core::{InstrumentId, Timestamp};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Venues whose Tardis collector sits in Tokyo (or Seoul for Upbit, matching
/// Tokyo live capture latency) and may therefore be substituted into `tok`
/// replays without cross-region lookahead bias.
pub const TOKYO_TARDIS_FALLBACK_VENUES: &[&str] = &[
    "BINANCE",
    "BITGET",
    "BYBIT",
    "GATE",
    "HYPERLIQUID",
    "LIGHTER",
    "OKX",
    "UPBIT",
];

/// Small gaps between adjacent primary segments caused by live segment rotation
/// (waiting for the next packet after the 15-minute boundary) are bridged as
/// primary rather than spliced with Tardis.
const PRIMARY_ROTATION_TOLERANCE_NS: i64 = 5 * 1_000_000_000;

/// Minimum uncovered gap (at the start or end of a window, or between primary
/// segments) that triggers Tardis fallback when primary has at least one
/// segment in the window.
const MIN_EDGE_FALLBACK_GAP_NS: i64 = 1_000_000_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplaySourceKind {
    Primary,
    TardisFallback,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplaySourceSpan {
    pub source: ReplaySourceKind,
    pub start_ns: Timestamp,
    pub end_ns: Timestamp,
}

/// True when `instrument`'s venue is in [`TOKYO_TARDIS_FALLBACK_VENUES`].
pub fn allows_tardis_fallback(instrument: &InstrumentId) -> bool {
    let Some((venue, _)) = instrument.as_str().split_once('.') else {
        return false;
    };
    TOKYO_TARDIS_FALLBACK_VENUES.contains(&venue)
}

/// Coalesce contiguous spans from the same source in a provenance log.
pub fn record_span(spans: &mut Vec<ReplaySourceSpan>, next: ReplaySourceSpan) {
    if next.start_ns >= next.end_ns {
        return;
    }
    if let Some(last) = spans.last_mut()
        && last.source == next.source
        && next.start_ns <= last.end_ns
    {
        last.end_ns = last.end_ns.max(next.end_ns);
        return;
    }
    spans.push(next);
}

/// Format a nanosecond UTC timestamp as ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ`) for
/// human-readable backfill instructions.
pub fn format_utc_iso(ts_ns: i64) -> String {
    DateTime::from_timestamp_nanos(ts_ns).to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// Build an actionable archive-only error message telling the operator how to
/// backfill the missing interval into `trds`.
pub fn missing_tardis_fallback_message(
    instrument: &InstrumentId,
    start_ns: i64,
    end_ns: i64,
    fallback_root: &Path,
) -> String {
    let start_iso = format_utc_iso(start_ns);
    let end_iso = format_utc_iso(end_ns);
    format!(
        "no primary or Tardis fallback archive covers {instrument} for {start_iso}..={end_iso}.\n\
         Fallback is archive-only (it does not call the Tardis API during replay).\n\
         To populate the trds archive, run:\n\
           MARKET_DATA_RECORDED_INSTRUMENTS=<tardis-instruments.json> \\\n\
           PYTHONPATH=src python3 scripts/market_data/backfill.py run \\\n\
             --exchange tardis \\\n\
             --start {start_iso} \\\n\
             --end {end_iso} \\\n\
             --market-data-root {}",
        fallback_root.display(),
    )
}

/// Locate the primary market directory for a Tokyo-native venue under
/// `market_data_root`, or `Ok(None)` if this instrument has no primary capture.
pub(crate) fn find_primary_market_dir(
    market_data_root: &Path,
    instrument: &InstrumentId,
) -> Result<Option<PathBuf>> {
    let Some((venue, _)) = instrument.as_str().split_once('.') else {
        return Ok(None);
    };
    let subdirs: &[&str] = match venue {
        "BINANCE" => &["binance/spot/events", "binance/usdm/events"],
        "BITGET" => &["bitget/spot/events", "bitget/perp/events"],
        "BYBIT" => &["bybit/spot/events", "bybit/linear/events"],
        "GATE" => &["gate/spot/events", "gate/perp/events"],
        "HYPERLIQUID" => &["hyperliquid/events"],
        "LIGHTER" => &["lighter/perp/events"],
        "OKX" => &["okx/spot/events", "okx/swap/events"],
        "UPBIT" => &["upbit/events"],
        _ => return Ok(None),
    };
    for rel in subdirs {
        let events_dir = market_data_root.join(rel);
        if !events_dir.is_dir() {
            continue;
        }
        if let Some(dir_name) = market_dir_name(&events_dir, instrument.as_str())? {
            return Ok(Some(events_dir.join(dir_name)));
        }
    }
    Ok(None)
}

/// Plan contiguous `(Primary | TardisFallback)` spans covering `[start_ns, end_ns)`.
///
/// Primary segments win wherever they exist. Uncovered gaps (missing segments
/// or missing instrument archive) are assigned to `TardisFallback` and verified
/// against `fallback_root` before returning.
pub(crate) fn plan_replay_spans(
    primary_root: &Path,
    fallback_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<(Vec<ReplaySourceSpan>, Option<PathBuf>)> {
    let start_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
    let end_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;

    let mut primary_intervals: Vec<(i64, i64)> = Vec::new();
    if let Some(primary_dir) = find_primary_market_dir(primary_root, instrument)? {
        let files = discover_avro_files(&primary_dir, start_i64, end_i64)?;
        for path in files {
            let Some(file) = parse_avro_file_name(&path) else {
                continue;
            };
            let seg_start = file.start_ns.max(start_i64);
            let seg_end = file.stop_ns.unwrap_or(end_i64).min(end_i64);
            if seg_start < seg_end {
                primary_intervals.push((seg_start, seg_end));
            }
        }
    }

    if primary_intervals.is_empty() {
        let tardis_dir = verify_tardis_coverage(
            fallback_root,
            instrument,
            start_i64,
            end_i64,
            None,
        )?;
        return Ok((
            vec![ReplaySourceSpan {
                source: ReplaySourceKind::TardisFallback,
                start_ns,
                end_ns,
            }],
            Some(tardis_dir),
        ));
    }

    // Sort and coalesce primary intervals separated by normal segment-rotation
    // jitter (< PRIMARY_ROTATION_TOLERANCE_NS).
    primary_intervals.sort_by_key(|&(s, e)| (s, e));
    let mut merged: Vec<(i64, i64)> = Vec::with_capacity(primary_intervals.len());
    for (s, e) in primary_intervals {
        if let Some(last) = merged.last_mut()
            && s <= last.1.saturating_add(PRIMARY_ROTATION_TOLERANCE_NS)
        {
            last.1 = last.1.max(e);
        } else {
            merged.push((s, e));
        }
    }

    // Absorb tiny leading/trailing edge jitter (< MIN_EDGE_FALLBACK_GAP_NS)
    // into primary so a 50ms boundary offset doesn't create a spurious splice.
    if let Some(first) = merged.first_mut()
        && first.0 - start_i64 < MIN_EDGE_FALLBACK_GAP_NS
    {
        first.0 = start_i64;
    }
    if let Some(last) = merged.last_mut()
        && end_i64 - last.1 < MIN_EDGE_FALLBACK_GAP_NS
    {
        last.1 = end_i64;
    }

    let mut spans = Vec::new();
    let mut cursor = start_i64;
    let mut cached_tardis_dir: Option<PathBuf> = None;

    for (p_start, p_end) in merged {
        if cursor < p_start {
            let dir = verify_tardis_coverage(
                fallback_root,
                instrument,
                cursor,
                p_start,
                cached_tardis_dir.as_deref(),
            )?;
            cached_tardis_dir = Some(dir);
            spans.push(ReplaySourceSpan {
                source: ReplaySourceKind::TardisFallback,
                start_ns: cursor as Timestamp,
                end_ns: p_start as Timestamp,
            });
        }
        spans.push(ReplaySourceSpan {
            source: ReplaySourceKind::Primary,
            start_ns: p_start as Timestamp,
            end_ns: p_end as Timestamp,
        });
        cursor = p_end;
    }

    if cursor < end_i64 {
        let dir = verify_tardis_coverage(
            fallback_root,
            instrument,
            cursor,
            end_i64,
            cached_tardis_dir.as_deref(),
        )?;
        cached_tardis_dir = Some(dir);
        spans.push(ReplaySourceSpan {
            source: ReplaySourceKind::TardisFallback,
            start_ns: cursor as Timestamp,
            end_ns: end_i64 as Timestamp,
        });
    }

    Ok((spans, cached_tardis_dir))
}

fn verify_tardis_coverage(
    fallback_root: &Path,
    instrument: &InstrumentId,
    gap_start: i64,
    gap_end: i64,
    cached_dir: Option<&Path>,
) -> Result<PathBuf> {
    let tardis_dir = match cached_dir {
        Some(dir) => dir.to_path_buf(),
        None => match find_tardis_market_dir(fallback_root, instrument)? {
            Some(dir) => dir,
            None => bail!(
                "{}",
                missing_tardis_fallback_message(instrument, gap_start, gap_end, fallback_root)
            ),
        },
    };
    let files = discover_avro_files(&tardis_dir, gap_start, gap_end)?;
    if files.is_empty() {
        bail!(
            "{}",
            missing_tardis_fallback_message(instrument, gap_start, gap_end, fallback_root)
        );
    }
    Ok(tardis_dir)
}
