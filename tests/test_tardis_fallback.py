from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_data.fallback import (
    allows_tardis_fallback,
    find_catalog_gaps,
    missing_tardis_backfill_message,
    validate_fallback_colos,
)
from monte.signal_sampling.historical_research import HistoricalResearchConfig


class TardisFallbackTests(unittest.TestCase):
    def test_validate_fallback_colos_requires_tok_primary(self) -> None:
        self.assertEqual(validate_fallback_colos("tok", ["trds"]), ("trds",))
        self.assertEqual(validate_fallback_colos("tok", ["trds", "trds"]), ("trds",))
        self.assertEqual(validate_fallback_colos("fal", []), ())
        with self.assertRaises(ValueError):
            validate_fallback_colos("fal", ["trds"])
        with self.assertRaises(ValueError):
            validate_fallback_colos("tok", ["fal"])

    def test_allows_tardis_fallback_only_for_tokyo_native_venues(self) -> None:
        for inst in (
            "BINANCE.BTCUSDT",
            "BITGET.BTCUSDTP",
            "BYBIT.BTCUSDTP",
            "GATE.BTCUSDTP",
            "HYPERLIQUID.BTCUSDCP",
            "LIGHTER.BTCUSDCP",
            "OKX.BTCUSDTP",
            "UPBIT.BTCKRW",
        ):
            self.assertTrue(allows_tardis_fallback(inst), inst)
        for inst in (
            "COINBASE.BTCUSD",
            "KRAKEN.BTCUSD",
            "POLYMARKET.TEST",
            "CDC.BTCUSDT",
            "KUCOIN.BTCUSDTP",
            "KURU2.MONUSDC",
        ):
            self.assertFalse(allows_tardis_fallback(inst), inst)

    def test_find_catalog_gaps_detects_missing_segment_and_bridges_rotation(self) -> None:
        # 2026-12-01 00:00:00 UTC
        day_start = 1_796_083_200_000_000_000
        seg = 900 * 1_000_000_000  # 15 min
        with TemporaryDirectory() as tmp:
            cat = Path(tmp)
            manifest_path = cat / "BINANCE" / "BTCUSDTP" / "default" / "2026-12-01" / "manifest.json"
            manifest_path.parent.mkdir(parents=True, exist_ok=True)
            # Segments cover [0, 15m), [15m+2s, 30m) (2s rotation jitter -> bridged),
            # then MISSING [30m, 45m), then [45m, 60m).
            manifest = {
                "instrument_id": "BINANCE.BTCUSDTP",
                "segments": [
                    {"start_ns": day_start, "end_ns": day_start + seg},
                    {"start_ns": day_start + seg + 2_000_000_000, "end_ns": day_start + 2 * seg},
                    {"start_ns": day_start + 3 * seg, "end_ns": day_start + 4 * seg},
                ],
            }
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

            gaps = find_catalog_gaps(
                cat,
                "BINANCE.BTCUSDTP",
                day_start,
                day_start + 4 * seg,
            )
            self.assertEqual(gaps, [(day_start + 2 * seg, day_start + 3 * seg)])

    def test_missing_tardis_backfill_message_has_command(self) -> None:
        day_start = 1_796_083_200_000_000_000
        msg = missing_tardis_backfill_message(
            "OKX.BTCUSDTP",
            day_start,
            day_start + 900_000_000_000,
            "/data/market_data/trds",
        )
        self.assertIn("scripts/market_data/backfill.py run", msg)
        self.assertIn("--exchange tardis", msg)
        self.assertIn("2026-12-01T00:00:00Z", msg)
        self.assertIn("2026-12-01T00:15:00Z", msg)
        self.assertIn("/data/market_data/trds", msg)

    def test_historical_research_config_from_dict_with_trds_fallback(self) -> None:
        with TemporaryDirectory() as tmp:
            cfg = HistoricalResearchConfig.from_dict(
                {
                    "colo": "tok",
                    "fallback_colos": ["trds"],
                    "market_data_root": f"{tmp}/md",
                    "catalog_root": f"{tmp}/cat",
                    "remote": "hetzner:algo-trading",
                }
            )
            self.assertEqual(cfg.fallback_colos, ("trds",))
            self.assertEqual(cfg.fallback_market_data_root, Path(f"{tmp}/md/trds"))
            self.assertEqual(cfg.fallback_catalog_root, Path(f"{tmp}/cat/trds"))
            self.assertIsNotNone(cfg.tardis_fallback_object_store)

            with self.assertRaises(ValueError):
                HistoricalResearchConfig.from_dict(
                    {
                        "colo": "fal",
                        "fallback_colos": ["trds"],
                        "market_data_root": f"{tmp}/md",
                        "catalog_root": f"{tmp}/cat",
                    }
                )


if __name__ == "__main__":
    unittest.main()
