import asyncio
import json
import logging
import os
import signal
from datetime import datetime, timezone
import websockets
from aiokafka import AIOKafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")

SYMBOLS = ["btcusdt", "ethusdt", "solusdt"]
URL = "wss://stream.binance.com:9443/stream?streams=" + "/".join(f"{s}@trade" for s in SYMBOLS)
BOOTSTRAP = os.environ.get("BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = "crypto.prices.raw"
MAX_DELAY = 30

def ms_to_iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()

async def main():
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP)
    await producer.start()
    log.info("Connecté à Redpanda sur %s", BOOTSTRAP)
    sent = 0
    delay = 1
    try:
        while True:
            try:
                async with websockets.connect(URL, close_timeout=2) as ws:
                    log.info("Connecté à Binance : %s", ", ".join(SYMBOLS))
                    delay = 1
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
                        sent += 1
                        if sent % 100 == 0:
                            log.info("%d messages envoyés", sent)
                reason = "fermée par Binance"
            except (websockets.exceptions.WebSocketException, OSError) as exc:
                reason = f"perdue ({exc})"
            log.warning("Connexion %s. Nouvelle tentative dans %d s", reason, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_DELAY)
    finally:
        await producer.stop()
        log.info("Producteur arrêté après %d messages", sent)

def request_stop(signum, frame):
    raise KeyboardInterrupt

signal.signal(signal.SIGTERM, request_stop)

try:
    asyncio.run(main())
except KeyboardInterrupt:
    log.info("Arrêt demandé")
