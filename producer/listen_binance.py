import asyncio
import json
from datetime import datetime, timezone
import websockets
from aiokafka import AIOKafkaProducer

SYMBOLS = ["btcusdt", "ethusdt", "solusdt"]
URL = "wss://stream.binance.com:9443/stream?streams=" + "/".join(f"{s}@trade" for s in SYMBOLS)
BOOTSTRAP = "localhost:19092"
TOPIC = "crypto.prices.raw"

def ms_to_iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()

async def main():
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP)
    await producer.start()
    try:
        async with websockets.connect(URL) as ws:
            async for message in ws:
                trade = json.loads(message)["data"]
                raw = {
                    "trade_id": trade["t"],
                    "symbol": trade["s"],
                    "price": float(trade["p"]),
                    "exchange_timestamp": ms_to_iso(trade["T"]),
                    "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                }
                await producer.send_and_wait(
                    TOPIC,
                    key=raw["symbol"].encode("utf-8"),
                    value=json.dumps(raw).encode("utf-8"),
                )
    finally:
        await producer.stop()

asyncio.run(main())