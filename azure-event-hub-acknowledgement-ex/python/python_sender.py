import asyncio
import json
import logging
import os
import time
from datetime import datetime
from typing import Optional

from azure.eventhub import EventData, EventDataBatch, TransportType
from azure.eventhub.aio import EventHubProducerClient
from dotenv import load_dotenv

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class EventHubSender:
    def __init__(
        self,
        connection_str: str,
        eventhub_name: str,
        timeout: float = 30.0,
        max_retries: int = 3,
    ):
        self.connection_str = connection_str
        self.eventhub_name = eventhub_name
        self.timeout = timeout
        self.max_retries = max_retries
        self.producer: Optional[EventHubProducerClient] = None

    async def connect(self) -> None:
        self.producer = EventHubProducerClient.from_connection_string(
            self.connection_str,
            eventhub_name=self.eventhub_name,
            transport_type=TransportType.Amqp,
        )
        await self.producer.__aenter__()

    async def close(self) -> None:
        if self.producer:
            await self.producer.__aexit__(None, None, None)
            self.producer = None

    async def _send_with_retry(
        self,
        event_batch: EventDataBatch,
        partition_key: Optional[str] = None,
    ) -> dict:
        if self.producer is None:
            raise RuntimeError("Producer is not connected. Call connect() first.")

        last_exception: Optional[Exception] = None

        for attempt in range(self.max_retries):
            try:
                start_time = time.time()

                await asyncio.wait_for(
                    self.producer.send_batch(event_batch),
                    timeout=self.timeout,
                )

                elapsed = time.time() - start_time
                logger.info(f"Sent {len(event_batch)} events in {elapsed:.2f}s")

                return {
                    "success": True,
                    "events_sent": len(event_batch),
                    "elapsed_time": elapsed,
                    "partition_key": partition_key,
                    "attempt": attempt + 1,
                }

            except asyncio.TimeoutError as e:
                last_exception = e
                logger.warning(
                    f"Timeout sending events (attempt {attempt + 1}/{self.max_retries})"
                )

            except Exception as e:
                last_exception = e
                logger.error(
                    f"Error sending events (attempt {attempt + 1}/{self.max_retries}): {e}"
                )

            if attempt < self.max_retries - 1:
                wait_time = min(2**attempt, 10)
                logger.info(f"Retrying in {wait_time}s...")
                await asyncio.sleep(wait_time)

        raise RuntimeError(
            f"Failed to send events after {self.max_retries} attempts: {last_exception}"
        )

    async def send_events(
        self,
        events: list,
        partition_key: Optional[str] = None,
    ) -> dict:
        if not self.producer:
            await self.connect()

        if self.producer is None:
            raise RuntimeError("Producer is not connected.")

        try:
            batch = await self.producer.create_batch(partition_key=partition_key)

            for event in events:
                event_data = EventData(
                    body=json.dumps(event).encode("utf-8"),
                )
                event_data.content_type = "application/json"
                event_data.properties = {
                    "timestamp": datetime.utcnow().isoformat(),
                    "event_type": event.get("type", "unknown"),
                }

                try:
                    batch.add(event_data)
                except ValueError:
                    await self._send_with_retry(batch, partition_key)
                    batch = await self.producer.create_batch(
                        partition_key=partition_key
                    )
                    batch.add(event_data)

            if len(batch) > 0:
                return await self._send_with_retry(batch, partition_key)

            return {"success": True, "events_sent": 0}

        except Exception as e:
            logger.error(f"Failed to send events: {e}")
            raise

    async def send_single_event(
        self,
        event: dict,
        partition_key: Optional[str] = None,
    ) -> dict:
        return await self.send_events([event], partition_key)


async def main():
    load_dotenv()

    connection_str = os.environ.get(
        "EVENT_HUB_CONNECTION_STR",
        "Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=<key_name>;SharedAccessKey=<key>",
    )
    eventhub_name = os.environ.get("EVENT_HUB_NAME", "my-event-hub")

    sender = EventHubSender(
        connection_str=connection_str,
        eventhub_name=eventhub_name,
        timeout=30.0,
        max_retries=3,
    )

    try:
        await sender.connect()

        test_events = [
            {
                "id": "evt-001",
                "type": "user_created",
                "data": {"user_id": "123", "name": "John Doe"},
                "timestamp": datetime.utcnow().isoformat(),
            },
            {
                "id": "evt-002",
                "type": "order_placed",
                "data": {"order_id": "456", "amount": 99.99},
                "timestamp": datetime.utcnow().isoformat(),
            },
        ]

        result = await sender.send_events(test_events, partition_key="user-123")
        print(f"Send result: {result}")

        single_result = await sender.send_single_event(
            {"id": "evt-003", "type": "test", "message": "Hello Event Hub"},
            partition_key="test-key",
        )
        print(f"Single event result: {single_result}")

    finally:
        await sender.close()


if __name__ == "__main__":
    asyncio.run(main())
