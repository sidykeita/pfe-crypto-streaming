from collections import deque
from datetime import datetime, timedelta
import logging
import os

import faust

logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.environ.get("BOOTSTRAP_SERVERS", "localhost:19092")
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


raw_topic = app.topic("crypto.prices.raw", value_type=Trade)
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