import asyncio
import glob
import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone

import pandas as pd
from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient

RATE = 10            # events per second (brief: 5-20)
TOTAL = int(sys.argv[1]) if len(sys.argv) > 1 else 300
SEED = 42            # fixed seed: same events every run
HUB = "shopping-events"
MAX_RETRIES = 3

conn = os.environ["EVENTHUB_CONN"]          # never hard-code the key
df = pd.read_csv(glob.glob("data/raw/*.csv")[0])
rng = random.Random(SEED)
replay_start = datetime.now(timezone.utc)   # recorded replay-start time
print("Replay start (UTC):", replay_start.isoformat())
print("ALL EVENTS ARE SIMULATED from the Kaggle rows; not an original clickstream.")


def make_event(i):
    row = df.iloc[i % len(df)]
    return {
        "event_id": "evt-%06d" % i,
        "product_id": str(row["ProductID"]),
        "category": row["ProductCategory"],
        "event_type": rng.choices(["view", "cart", "purchase"], [0.6, 0.3, 0.1])[0],
        "metric_value": (float(row["CustomerSatisfaction"]) - 3) / 2,   # -1..1
        "latency_ms": round(rng.uniform(80, 600), 1),                   # simulated
        "event_timestamp": (replay_start + timedelta(seconds=i / RATE))
                           .strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "origin": "simulated",
    }


async def send_batch(producer, events):
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            batch = await producer.create_batch()
            for ev in events:
                batch.add(EventData(json.dumps(ev)))
            await producer.send_batch(batch)
            return True
        except Exception as exc:                      # failed send handling
            wait = 2 ** attempt
            print("Send failed (attempt %d/%d): %s. Retrying in %ds"
                  % (attempt, MAX_RETRIES, exc, wait))
            await asyncio.sleep(wait)
    with open("failed_events.jsonl", "a") as f:       # keep what we could not send
        for ev in events:
            f.write(json.dumps(ev) + "\n")
    return False


async def main():
    sent = failed = 0
    producer = EventHubProducerClient.from_connection_string(conn, eventhub_name=HUB)
    try:
        async with producer:
            i = 0
            while i < TOTAL:
                events = [make_event(j) for j in range(i, min(i + RATE, TOTAL))]
                ok = await send_batch(producer, events)
                sent += len(events) if ok else 0
                failed += 0 if ok else len(events)
                i += len(events)
                print("Batch sent: %d events | total sent %d | failed %d" % (len(events), sent, failed))
                await asyncio.sleep(1)                # pacing: RATE events per second
    except (KeyboardInterrupt, asyncio.CancelledError):
        print("Shutdown requested: closing cleanly.")
    finally:
        print("Finished. Sent: %d | Failed: %d" % (sent, failed))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass