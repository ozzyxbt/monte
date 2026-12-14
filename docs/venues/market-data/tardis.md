# Tardis.dev Historical Backfill (`trds`)

Historical tick-level L2 order book, `book_ticker` BBO, and trade backfills from [Tardis.dev](https://tardis.dev/) for all 13 crypto venues `monte` supports (**Binance**, **Bitget**, **Bybit**, **Coinbase**, **Crypto.com**, **Gate.io**, **Hyperliquid**, **Kraken**, **KuCoin**, **Lighter**, **OKX**, **Polymarket**, and **Upbit**), stored under dedicated colo `trds` with `monte`'s canonical instrument IDs.

| | |
| --- | --- |
| **Products & IDs** | Canonical `monte` symbols across all 13 venues: `BINANCE.*`, `BITGET.*`, `BYBIT.*`, `CDC.*`, `COINBASE.*`, `GATE.*`, `HYPERLIQUID.*`, `KRAKEN.*`, `KUCOIN.*`, `LIGHTER.*`, `OKX.*`, `POLYMARKET.*`, `UPBIT.*` |
| **Book** | Incremental L2 (`incremental_book_L2`) overlaid with native BBO (`book_ticker`), plus 1-minute periodic snapshots written during backfill |
| **Trades vs. book** | Inherits the underlying venue's `SourceExchange` rules |
| **Per-event updates** | L2 updates grouped per `(local_timestamp, is_snapshot)`; `book_ticker` overlaid by exchange `timestampNs` freshness |
| **Clock** | Replay on `receivedTimestampNs` (**Tardis's collector clock**, e.g. GCP `asia-northeast1` Tokyo for Asian venues, not our `fal`/`tok` hosts); exchange `timestampNs` preserved |
| **Seeding & backfill** | Backfill seeds from `00:00 UTC` of the start day and writes 1-minute snapshots into `events/`, so replay seeds close to any start time |
| **Simulation & trading** | Uses the underlying venue's queue model, fee schedule, and contract multipliers (backfill-only; no live Tardis recorder) |
| **Units** | Venue-native units archived (`GATE.*P`, `KUCOIN.*P`, and `OKX.*P` contract counts scaled automatically at replay via `instrument-metadata.json`; all other supported venues are base-unit sized) |
| **Colo** | Dedicated `trds` colo (`/data/market_data/trds`, `trds/market-data/v1/`) so Tardis collector clocks never mix with live `fal`/`tok` recordings |

::: warning Watch out
- **Collector clock is Tardis's, not `fal`/`tok`:** Tardis's `local_timestamp` reflects arrival at Tardis's collectors. Keep Tardis segments in colo `trds` so live colos never mix collector clocks.
- **Historical depth depends on Tardis billing interval:** Monthly Tardis plans include 4 months of history; yearly plans include 4+ years. First day of every UTC month is downloadable without an API key (used for tests and smoke runs).
- **Coinbase ToS restrictions:** Tardis's Coinbase data requires the **All Exchanges** plan and carries Coinbase market data license restrictions (including a ban on AI/ML training and redistribution).
- **Only linear perps, spot, and prediction markets are supported:** Dated delivery futures (`BTCUSDT_260626`), Bitget coin-M (`BTCUSD_CM`), Bybit inverse perps (`BTCUSD`), Gate USD inverse perps (`BTC_USD`), KuCoin inverse perps (`ETHUSDM`), and OKX USD-margined inverse swaps (`BTC-USD-SWAP`) are refused at resolution time to match `monte`'s native venue resolvers.
:::

## How the Feed Works

### Instruments

`tardis_backfill` resolves each `(exchange, symbol)` entry in `MARKET_DATA_RECORDED_INSTRUMENTS` against `GET https://api.tardis.dev/v1/exchanges/{exchange}` (so historically delisted markets still resolve) and maps it onto `monte`'s canonical `InstrumentId`:

| Tardis `exchange` | `monte` Venue | Kind | Example Tardis `symbol` | Canonical `InstrumentId` |
| --- | --- | --- | --- | --- |
| `binance` | `BINANCE` | Spot | `BTCUSDT` | `BINANCE.BTCUSDT` |
| `binance-futures` | `BINANCE` | Linear Perp | `BTCUSDT` | `BINANCE.BTCUSDTP` |
| `bitget` | `BITGET` | Spot | `BTCUSDT` | `BITGET.BTCUSDT` |
| `bitget-futures` | `BITGET` | Linear Perp | `BTCUSDT` | `BITGET.BTCUSDTP` |
| `bybit-spot` | `BYBIT` | Spot | `BTCUSDT` | `BYBIT.BTCUSDT` |
| `bybit` | `BYBIT` | Linear Perp | `BTCUSDT` | `BYBIT.BTCUSDTP` |
| `coinbase` | `COINBASE` | Spot | `BTC-USD` | `COINBASE.BTCUSD` |
| `crypto-com` | `CDC` | Spot / Perp | `BTC_USDT`, `BTCUSD-PERP` | `CDC.BTCUSDT`, `CDC.BTCUSDP` |
| `gate-io` | `GATE` | Spot | `BTC_USDT` | `GATE.BTCUSDT` |
| `gate-io-futures` | `GATE` | Linear Perp | `BTC_USDT` | `GATE.BTCUSDTP` |
| `hyperliquid` | `HYPERLIQUID` | Perp / Spot | `BTC`, `@107`, `PURR-USDC`, `XYZ-TSLA` | `HYPERLIQUID.BTCUSDCP`, `HYPERLIQUID.HYPEUSDC`, `HYPERLIQUID.PURRUSDC`, `HYPERLIQUID.XYZ.TSLAUSDCP` |
| `kraken` | `KRAKEN` | Spot | `BTC-USD` | `KRAKEN.BTCUSD` |
| `kucoin` | `KUCOIN` | Spot | `BTC-USDT` | `KUCOIN.BTCUSDT` |
| `kucoin-futures` | `KUCOIN` | Linear Perp | `XBTUSDTM` | `KUCOIN.BTCUSDTP` |
| `lighter` | `LIGHTER` | Perp / Spot | `0` (numeric `market_id`) | `LIGHTER.ETHUSDCP` |
| `okex` | `OKX` | Spot | `BTC-USDT` | `OKX.BTCUSDT` |
| `okex-swap` | `OKX` | Linear Perp | `BTC-USDT-SWAP` | `OKX.BTCUSDTP` |
| `polymarket` | `POLYMARKET` | Prediction | `<token_id>` | `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>` |
| `upbit` | `UPBIT` | Spot | `KRW-BTC` | `UPBIT.BTCKRW` |

Opaque-ID venues also query their public metadata APIs: Hyperliquid `@index` spot & builder-dex perps (`HYPERLIQUID_INFO_URL`), Lighter numeric `market_id`s (`LIGHTER_REST_URL`), and Polymarket outcome `token_id`s (`POLYMARKET_GAMMA_URL`, which resolves closed/historical markets too). Every segment header embeds its `market_definition` JSON so replay and the catalog need no external config.

### Book

- **Inputs:** Tardis's downloadable CSV datasets (`incremental_book_L2`, `trades`, and `book_ticker`).
- **Seeding:** Tardis emits full L2 snapshots at `00:00 UTC` (and on collector reconnects). `tardis_backfill` streams from `00:00 UTC` of the first day to seed a `LocalBook`, writes a seed `Snapshot` at `WRITE_START_NS`, and writes a periodic `Snapshot` every 60 seconds into `events/`.
- **BBO overlay:** Because `incremental_book_L2` is throttled on several venues (e.g. 100 ms on Binance and post-May-2026 OKX; 500 ms–5 s on pre-Dec-2026 Hyperliquid) while `book_ticker` comes from native fast BBO channels, `TardisBookState` overlays fresher `Bbo` updates onto the canonical L2 book using exchange `timestampNs`, keeps the book uncrossed, and reconciles overlaid prices back to the canonical book once L2 depth catches up.

### Trades and book alignment

- Trades come from Tardis's `trades` CSV dataset with aggressor `side` (`buy`/`sell`), `price`, `size`, and optional `tradeId`.
- All three CSV streams (`incremental_book_L2`, `book_ticker`, `trades`) are stream-merged in monotonic `(receivedTimestampNs, timestampNs, sort_rank)` order in O(book) memory.

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (`local_timestamp` in µs × 1,000).
- **Venue clock:** `timestampNs` (`timestamp` in µs × 1,000), exposed as `venue_timestamp_ns`.

## Gaps and Validity

- **Daily reconnect gap:** Tardis re-subscribes WebSockets at `00:00 UTC` each day to capture fresh snapshots (typically a 300–3000 ms gap).
- **Optional `book_ticker` / `trades`:** On historical dates before a venue's `book_ticker` dataset existed (HTTP 404), `tardis_backfill` skips `book_ticker` cleanly and continues with `incremental_book_L2` + `trades`.
- **Feed validity** follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

### Configuration

- **Binary:** `tardis_backfill` (`crates/market_data_backfill/src/bin/tardis_backfill.rs`).
- **Recorded instruments file (`MARKET_DATA_RECORDED_INSTRUMENTS`):**

  ```json
  {
    "instruments": [
      { "exchange": "binance", "symbol": "BTCUSDT" },
      { "exchange": "binance-futures", "symbol": "BTCUSDT" },
      { "exchange": "bybit-spot", "symbol": "BTCUSDT" },
      { "exchange": "bybit", "symbol": "BTCUSDT" },
      { "exchange": "okex", "symbol": "BTC-USDT" },
      { "exchange": "okex-swap", "symbol": "BTC-USDT-SWAP" },
      { "exchange": "hyperliquid", "symbol": "BTC" }
    ]
  }
  ```

- **Environment variables:**

  | Variable | Required | Default | Notes |
  | --- | --- | --- | --- |
  | `TARDIS_API_KEY` | No* | *(none)* | Required for paid dates; omit for free 1st-of-month UTC sample days |
  | `TARDIS_API_URL` | No | `https://api.tardis.dev/v1` | Metadata API base URL |
  | `TARDIS_DATASETS_URL` | No | `https://datasets.tardis.dev/v1` | Datasets base URL (also accepts `file:///path` for local fixtures/tests) |
  | `HYPERLIQUID_INFO_URL` | No | `https://api.hyperliquid.xyz/info` | Used when resolving Hyperliquid `@index` spot or builder-dex symbols |
  | `MARKET_DATA_RECORDED_INSTRUMENTS` | Yes | *(none)* | Path to JSON file listing `{ "exchange", "symbol" }` entries |
  | `MARKET_DATA_SEGMENT_SPOOL` | Yes | *(none)* | Spool directory, or `none` for unregistered/local runs |

### Output

```text
MARKET_DATA_ROOT/   # e.g. /data/market_data/trds
  tardis/
    <tardis_exchange>/
      events/<tardis_symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Schema:** [tardis_market_event.avsc](../../../crates/market_data/schemas/tardis_market_event.avsc) (`io.tardis.marketdata.v1`).
- **Colo setup:** Add `trds,"Tardis.dev historical backfill"` to your installation's `deploy/colos.csv` so catalog upload, manifests, and `HistoricalResearchConfig(colo="trds")` recognize it.

### Backfill

Use `scripts/market_data/backfill.py` for the standard stage → verify → promote workflow (see [Data Backfill — Tardis](../../operations/data-backfill/README.md#tardis)):

```bash
MARKET_DATA_RECORDED_INSTRUMENTS=/path/to/tardis-instruments.json \
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange tardis \
  --start 2026-12-01T00:00:00Z \
  --end 2026-12-01T01:00:00Z \
  --market-data-root /data/market_data/trds \
  --segment-seconds 900
```
