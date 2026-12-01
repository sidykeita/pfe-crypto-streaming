from collections import deque
from datetime import datetime, timedelta, timezone
import logging
import os


import faust
from influxdb_client import Point, WritePrecision
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync

logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.environ.get("BOOTSTRAP_SERVERS", "localhost:19092")
INFLUXDB_URL = os.environ.get("INFLUXDB_URL", "http://localhost:8086")
INFLUXDB_ORG = os.environ["INFLUXDB_ORG"]
INFLUXDB_BUCKET = os.environ["INFLUXDB_BUCKET"]
INFLUXDB_TOKEN = os.environ["INFLUXDB_TOKEN"]
SYMBOLS = {"BTCUSDT", "ETHUSDT", "SOLUSDT"}

app = faust.App(
    "crypto-processor",
    broker=f"kafka://{BOOTSTRAP_SERVERS}",
    consumer_auto_offset_reset="latest",
)


class Trade(faust.Record, serializer="json"):
    trade_id: int
    symbol: str
    price: float
    exchange_timestamp: str
    ingestion_timestamp: str


class EnrichedTrade(faust.Record, serializer="json"):
    trade_id: int
    symbol: str
    price: float
    exchange_timestamp: str
    ingestion_timestamp: str
    processed_timestamp: str
    moving_avg: float
    std: float
    z_score: float
    variation_pct: float
    is_alert: bool


raw_topic = app.topic("crypto.prices.raw", value_type=Trade)
enriched_topic = app.topic("crypto.prices.enriched", value_type=EnrichedTrade)
# État en mémoire : perdu au redémarrage (simplification assumée du PoC)
last_trade_id: dict[str, int] = {}
WINDOW = timedelta(seconds=60)
SIGMA_THRESHOLD = 3
MIN_TRADES = 30
MIN_DEVIATION_PCT = 0.05
windows: dict[str, deque] = {}
window_sums: dict[str, float] = {}
window_sq_sums: dict[str, float] = {}


@app.agent(raw_topic)
async def process_trades(trades):
    async for trade in trades:
        if trade.symbol not in SYMBOLS or trade.price <= 0:
            logger.warning("Trade rejeté : %s", trade)
            continue
        if trade.trade_id <= last_trade_id.get(trade.symbol, 0):
            logger.warning("Doublon ignoré : %s %s", trade.symbol, trade.trade_id)
            continue
        last_trade_id[trade.symbol] = trade.trade_id
        ts = datetime.fromisoformat(trade.exchange_timestamp)
        window = windows.setdefault(trade.symbol, deque())
        window.append((ts, trade.price))
        window_sums[trade.symbol] = window_sums.get(trade.symbol, 0.0) + trade.price
        window_sq_sums[trade.symbol] = window_sq_sums.get(trade.symbol, 0.0) + trade.price**2
        while window[0][0] < ts - WINDOW:
            _, old_price = window.popleft()
            window_sums[trade.symbol] -= old_price
            window_sq_sums[trade.symbol] -= old_price**2
        n = len(window)
        moving_avg = window_sums[trade.symbol] / n
        variance = max(window_sq_sums[trade.symbol] / n - moving_avg**2, 0.0)
        std = variance**0.5
        z_score = (trade.price - moving_avg) / std if std > 0 else 0.0
        variation_pct = (trade.price - window[0][1]) / window[0][1] * 100
        deviation_pct = abs(trade.price - moving_avg) / moving_avg * 100
        is_alert = n >= MIN_TRADES and abs(z_score) > SIGMA_THRESHOLD and deviation_pct >= MIN_DEVIATION_PCT
        logger.log(
            logging.WARNING if is_alert else logging.INFO,
            "%s : %s %s prix=%s moy=%.2f ecart-type=%.4f z=%.2f var=%.3f%%",
            "ALERTE" if is_alert else "Trade valide",
            trade.symbol, trade.trade_id, trade.price,
            moving_avg, std, z_score, variation_pct,
        )

        enriched_topic.send_soon(
            key=trade.symbol.encode(),
            value=EnrichedTrade(
                trade_id=trade.trade_id,
                symbol=trade.symbol,
                price=trade.price,
                exchange_timestamp=trade.exchange_timestamp,
                ingestion_timestamp=trade.ingestion_timestamp,
                processed_timestamp=datetime.now(timezone.utc).isoformat(),
                moving_avg=moving_avg,
                std=std,
                z_score=z_score,
                variation_pct=variation_pct,
                is_alert=is_alert,
            ),
        )

@app.agent(enriched_topic)
async def store_trades(trades):
    latency_samples = []
    async with InfluxDBClientAsync(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG) as client:
        write_api = client.write_api()
        async for batch in trades.take(200, within=0.2):
            points = []
            ingested_times = []
            for trade in batch:
                event_time = datetime.fromisoformat(trade.exchange_timestamp)
                time_ns = round(event_time.timestamp() * 1000) * 1_000_000 + trade.trade_id % 1_000_000
                processed = datetime.fromisoformat(trade.processed_timestamp)
                ingested = datetime.fromisoformat(trade.ingestion_timestamp)
                ingested_times.append(ingested)
                latency_ms = (processed - ingested).total_seconds() * 1000
                points.append(
                    Point("crypto_enriched")
                    .tag("symbol", trade.symbol)
                    .field("price", float(trade.price))
                    .field("moving_avg", float(trade.moving_avg))
                    .field("std", float(trade.std))
                    .field("z_score", float(trade.z_score))
                    .field("variation_pct", float(trade.variation_pct))
                    .field("is_alert", bool(trade.is_alert))
                    .field("latency_ms", float(latency_ms))
                    .time(time_ns, write_precision=WritePrecision.NS)
                )
            if not points:
                continue
            try:
                await write_api.write(bucket=INFLUXDB_BUCKET, record=points)
            except Exception as exc:
                logger.error("Echec ecriture InfluxDB : lot de %d points : %s", len(points), exc)
                continue
            now = datetime.now(timezone.utc)
            for ingested in ingested_times:
                latency_samples.append((now - ingested).total_seconds() * 1000)
            if len(latency_samples) >= 1000:
                ordered = sorted(latency_samples)
                count = len(ordered)
                logger.info(
                    "Latence B+C sur %d messages : p50=%.0f p95=%.0f max=%.0f ms",
                    count, ordered[count // 2], ordered[int(count * 0.95)], ordered[-1],
                )
                latency_samples.clear()