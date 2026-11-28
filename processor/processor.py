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


@app.agent(raw_topic)
async def process_trades(trades):
    async for trade in trades:
        if trade.symbol not in SYMBOLS or trade.price <= 0:
            logger.warning("Trade rejeté : %s", trade)
            continue
        logger.info("Trade valide : %s %s %s", trade.symbol, trade.trade_id, trade.price)