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
windows: dict[str, deque] = {}
window_sums: dict[str, float] = {}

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
        while window[0][0] < ts - WINDOW:
            _, old_price = window.popleft()
            window_sums[trade.symbol] -= old_price
        moving_avg = window_sums[trade.symbol] / len(window)
        variation_pct = (trade.price - window[0][1]) / window[0][1] * 100
        logger.info(
            "Trade valide : %s %s prix=%s moy=%.2f var=%.3f%%",
            trade.symbol, trade.trade_id, trade.price, moving_avg, variation_pct,
        )