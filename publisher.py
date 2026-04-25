"""
Publisher demo — mengirim event ke aggregator.
Mensimulasikan at-least-once delivery dengan mengirim duplikat.
Digunakan juga sebagai service terpisah di Docker Compose.
"""

import asyncio
import os
import time
import uuid
from datetime import datetime, timezone

import httpx

AGGREGATOR_URL = os.getenv("AGGREGATOR_URL", "http://localhost:8080")
TOTAL_EVENTS = 6000       # >= 5000 sesuai spesifikasi
DUPLICATE_RATE = 0.20     # 20% duplikat
BATCH_SIZE = 100


def make_event(topic: str, event_id: str, source: str = "publisher-demo") -> dict:
    return {
        "topic": topic,
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "payload": {"seq": event_id, "demo": True},
    }


async def publish_batch(client: httpx.AsyncClient, events: list[dict]):
    resp = await client.post(
        f"{AGGREGATOR_URL}/publish",
        json={"events": events},
        timeout=30.0,
    )
    resp.raise_for_status()
    return resp.json()


async def main():
    topics = ["user.login", "order.created", "payment.processed", "error.log"]
    unique_ids = [str(uuid.uuid4()) for _ in range(int(TOTAL_EVENTS * (1 - DUPLICATE_RATE)))]

    # Buat daftar event dengan 20% duplikat
    import random
    events_to_send = []
    for i in range(TOTAL_EVENTS):
        if i < len(unique_ids):
            eid = unique_ids[i]
        else:
            # Pilih ID yang sudah ada (duplikat)
            eid = random.choice(unique_ids)
        topic = random.choice(topics)
        events_to_send.append(make_event(topic=topic, event_id=eid))

    print(f"[Publisher] Mengirim {TOTAL_EVENTS} events ke {AGGREGATOR_URL}")
    print(f"[Publisher] ~{int(TOTAL_EVENTS * DUPLICATE_RATE)} di antaranya adalah duplikat")

    start = time.monotonic()
    total_received = 0
    total_queued = 0
    total_dup = 0

    async with httpx.AsyncClient() as client:
        # Tunggu aggregator siap
        for _ in range(20):
            try:
                await client.get(f"{AGGREGATOR_URL}/health", timeout=3.0)
                break
            except Exception:
                await asyncio.sleep(1)

        # Kirim batch
        for i in range(0, len(events_to_send), BATCH_SIZE):
            batch = events_to_send[i:i + BATCH_SIZE]
            result = await publish_batch(client, batch)
            total_received += result["received"]
            total_queued += result["queued"]
            total_dup += result["duplicates_rejected"]

    elapsed = time.monotonic() - start
    throughput = TOTAL_EVENTS / elapsed

    print(f"\n[Publisher] Selesai dalam {elapsed:.2f}s")
    print(f"  Received by server : {total_received}")
    print(f"  Queued (unique)    : {total_queued}")
    print(f"  Duplicates dropped : {total_dup}")
    print(f"  Throughput         : {throughput:.0f} events/s")

    # Tampilkan stats dari aggregator
    async with httpx.AsyncClient() as client:
        stats = (await client.get(f"{AGGREGATOR_URL}/stats")).json()
        print(f"\n[Aggregator Stats] {stats}")


if __name__ == "__main__":
    asyncio.run(main())
