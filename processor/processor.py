import os
import faust

BOOTSTRAP_SERVERS = os.environ.get("BOOTSTRAP_SERVERS", "localhost:19092")

app = faust.App(
    "crypto-processor",
    broker=f"kafka://{BOOTSTRAP_SERVERS}",
    consumer_auto_offset_reset="latest",
)

raw_topic = app.topic("crypto.prices.raw", value_serializer="json")


@app.agent(raw_topic)
async def show_messages(stream):
    async for message in stream:
        print(message, flush=True)