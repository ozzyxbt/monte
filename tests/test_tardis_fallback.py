from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_data.fallback import (
    allows_tardis_fallback,
    find_catalog_gaps,
    get_latency_between,
    get_latency_between_ns,
    get_tardis_colo_for_exchange,
    get_tardis_shift_ns,
    missing_tardis_backfill_message,
    validate_fallback_colos,
)
from monte.signal_sampling.historical_research import HistoricalResearchConfig


class TardisFallbackTests(unittest.TestCase):
    def test_tardis_colo_and_latency_matrix(self) -> None:
        self.assertEqual(get_tardis_colo_for_exchange("coinbase"), "nova")
        self.assertEqual(get_tardis_colo_for_exchange("COINBASE"), "nova")
        self.assertEqual(get_tardis_colo_for_exchange("kraken"), "lon")
        self.assertEqual(get_tardis_colo_for_exchange("polymarket"), "lon")
        self.assertEqual(get_tardis_colo_for_exchange("binance-futures"), "tok")
        self.assertEqual(get_tardis_colo_for_exchange("upbit"), "tok")
        self.assertIsNone(get_tardis_colo_for_exchange("unknown-exchange"))

        self.assertEqual(get_latency_between("tok", "nova"), 106)
        self.assertEqual(get_latency_between("nova", "tok"), 106)
        self.assertEqual(get_latency_between("tok", "lon"), 112)
        self.assertEqual(get_latency_between("tok", "fal"), 118)
        self.assertEqual(get_latency_between("tok", "tok"), 0)
        self.assertIsNone(get_latency_between("tok", "mars"))

        self.assertEqual(
            get_tardis_shift_ns("COINBASE.BTCUSD", "tok"),
            get_latency_between_ns("nova", "tok"),
        )
        self.assertEqual(get_tardis_shift_ns("BINANCE.BTCUSDT", "tok"), 0)
        self.assertEqual(
            get_tardis_shift_ns("BINANCE.BTCUSDT", "fal"),
            get_latency_between_ns("tok", "fal"),
        )
        self.assertIsNone(get_tardis_shift_ns("KURU2.MONUSDC", "tok"))

    def test_validate_fallback_colos_accepts_known_colos_and_rejects_unknown(self) -> None:
        self.assertEqual(validate_fallback_colos("tok", ["trds"]), ("trds",))
        self.assertEqual(validate_fallback_colos("fal", ["trds"]), ("trds",))
        self.assertEqual(validate_fallback_colos("tok", ["trds", "trds"]), ("trds",))
        self.assertEqual(validate_fallback_colos("fal", []), ())
        with self.assertRaises(ValueError):
            validate_fallback_colos("mars", ["trds"])
        with self.assertRaises(ValueError):
            validate_fallback_colos("tok", ["fal"])

    def test_allows_tardis_fallback_zero_shift_and_cross_colo(self) -> None:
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
            self.assertTrue(allows_tardis_fallback(inst, target_colo="tok"), inst)
            self.assertTrue(allows_tardis_fallback(inst, target_colo="fal"), inst)

        # Cross-region venues are excluded from zero-shift mode, but enabled
        # when target_colo is specified (shifted by get_latency_between).
        self.assertFalse(allows_tardis_fallback("COINBASE.BTCUSD"))
        self.assertTrue(allows_tardis_fallback("COINBASE.BTCUSD", target_colo="tok"))
        self.assertFalse(allows_tardis_fallback("KRAKEN.BTCUSD"))
        self.assertTrue(allows_tardis_fallback("KRAKEN.BTCUSD", target_colo="tok"))
        self.assertFalse(allows_tardis_fallback("KURU2.MONUSDC", target_colo="tok"))

    def test_find_catalog_gaps_detects_missing_segment_and_bridges_rotation(self) -> None:
        day_start = 1_796_083_200_000_000_000
        seg = 900 * 1_000_000_000  # 15 min
        with TemporaryDirectory() as tmp:
            cat = Path(tmp)
            manifest_path = cat / "BINANCE" / "BTCUSDTP" / "default" / "2026-12-01" / "manifest.json"
            manifest_path.parent.mkdir(parents=True, exist_ok=True)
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
            for primary_colo in ("tok", "fal"):
                cfg = HistoricalResearchConfig.from_dict(
                    {
                        "colo": primary_colo,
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
                        "colo": "mars",
                        "fallback_colos": ["trds"],
                        "market_data_root": f"{tmp}/md",
                        "catalog_root": f"{tmp}/cat",
                    }
                )

    def test_prefetch_falls_back_on_missing_primary_manifest_and_errors_with_backfill_cmd(
        self,
    ) -> None:
        import subprocess
        from monte.signal_sampling.historical_research import HistoricalResearchClient

        day_start = 1_796_083_200_000_000_000  # 2026-12-01T00:00:00Z
        day_end = day_start + 900_000_000_000
        with TemporaryDirectory() as tmp:
            cfg = HistoricalResearchConfig(
                colo="tok",
                fallback_colos=("trds",),
                market_data_root=Path(tmp) / "md" / "tok",
                catalog_root=Path(tmp) / "cat" / "tok",
                fallback_market_data_root=Path(tmp) / "md" / "trds",
                fallback_catalog_root=Path(tmp) / "cat" / "trds",
                remote="hetzner:bucket",
            )
            client = HistoricalResearchClient(cfg)

            def missing_remote_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                raise subprocess.CalledProcessError(1, argv, stderr="object not found")

            # Both primary and trds remote manifests are missing -> must NOT crash
            # with raw CalledProcessError; must raise FileNotFoundError with
            # actionable tardis_backfill instructions.
            with self.assertRaises(FileNotFoundError) as ctx:
                client.prefetch(
                    ["BINANCE.BTCUSDT"],
                    start=day_start,
                    end=day_end,
                    execute=True,
                    runner=missing_remote_runner,
                )
            msg = str(ctx.exception)
            self.assertIn("scripts/market_data/backfill.py run", msg)
            self.assertIn("--exchange tardis", msg)

    def test_remote_research_client_forwards_fallback_and_provenance(self) -> None:
        from monte.signal_sampling.historical_research import (
            RemoteHistoricalResearchClient,
            RemoteHistoricalResearchConfig,
        )

        cfg = RemoteHistoricalResearchConfig(
            host="research.example",
            colo="tok",
            fallback_colos=("trds",),
            market_data_root="/data/market_data/tok",
            catalog_root="/data/monte-catalog/tok",
            fallback_market_data_root="/data/market_data/trds",
            fallback_catalog_root="/data/monte-catalog/trds",
        )
        client = RemoteHistoricalResearchClient(cfg)
        prefetch_cmd = client._remote_prefetch_command(
            instruments=["COINBASE.BTCUSD"],
            start="2026-12-01T00:00:00Z",
            end="2026-12-01T01:00:00Z",
            channel="default",
            refresh_manifest=False,
        )
        self.assertIn("--fallback-colo trds", prefetch_cmd)
        self.assertIn("--fallback-market-data-root /data/market_data/trds", prefetch_cmd)

        sampling_cmd = client._remote_signal_sampling_command(
            "/tmp/spec.json", "/tmp/out.csv"
        )
        self.assertIn("MARKET_DATA_COLO=tok", sampling_cmd)
        self.assertIn("MARKET_DATA_FALLBACK_ROOT=/data/market_data/trds", sampling_cmd)
        self.assertIn("MARKET_DATA_PROVENANCE_PATH=/tmp/out.csv.source_manifest.json", sampling_cmd)

        sim_cmd = client._remote_simulation_command(
            "/tmp/run/simulation.json", "/tmp/run/summary.json"
        )
        self.assertIn("MARKET_DATA_COLO=tok", sim_cmd)
        self.assertIn("MARKET_DATA_FALLBACK_ROOT=/data/market_data/trds", sim_cmd)
        self.assertIn("MARKET_DATA_PROVENANCE_PATH=/tmp/run/source_manifest.json", sim_cmd)


if __name__ == "__main__":
    unittest.main()
