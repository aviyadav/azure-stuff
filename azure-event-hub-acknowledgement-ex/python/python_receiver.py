import asyncio
import json
import logging
import os
import time
from typing import Awaitable, Callable, Optional

from azure.eventhub import EventData, TransportType
from azure.eventhub.aio import EventHubConsumerClient
from azure.eventhub.extensions.checkpointstoreblobaio import BlobCheckpointStore
from dotenv import load_dotenv

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class EventHubReceiver:
    def __init__(
        self,
        connection_str: str,
        eventhub_name: str,
        consumer_group: str = "$Default",
        storage_conn_str: Optional[str] = None,
        container_name: str = "checkpoints",
        timeout: float = 30.0,
        max_retries: int = 3,
        prefetch: int = 100,
    ):
        self.connection_str = connection_str
        self.eventhub_name = eventhub_name
        self.consumer_group = consumer_group
        self.storage_conn_str = storage_conn_str
        self.container_name = container_name
        self.timeout = timeout
        self.max_retries = max_retries
        self.prefetch = prefetch
        self.client: Optional[EventHubConsumerClient] = None
        self.checkpoint_store: Optional[BlobCheckpointStore] = None
        self.running = False

    async def connect(self) -> None:
        if self.storage_conn_str:
            self.checkpoint_store = BlobCheckpointStore.from_connection_string(
                self.storage_conn_str,
                container_name=self.container_name,
            )

        self.client = EventHubConsumerClient.from_connection_string(
            self.connection_str,
            consumer_group=self.consumer_group,
            eventhub_name=self.eventhub_name,
            checkpoint_store=self.checkpoint_store,
            transport_type=TransportType.Amqp,
        )

    async def close(self) -> None:
        self.running = False
        if self.client:
            await self.client.close()
            self.client = None
        if self.checkpoint_store:
            await self.checkpoint_store.close()
            self.checkpoint_store = None

    async def _process_event(
        self,
        partition_id: str,
        event: EventData,
        handler: Callable[[dict], Awaitable[bool]],
    ) -> bool:
        try:
            body = json.loads(event.body_as_str(encoding="utf-8"))

            event_info = {
                "partition_id": partition_id,
                "offset": event.offset,
                "sequence_number": event.sequence_number,
                "enqueued_time": event.enqueued_time.isoformat()
                if event.enqueued_time
                else None,
                "properties": dict(event.properties) if event.properties else {},
                "content_type": event.content_type,
                "data": body,
            }

            logger.info(
                f"Received event: {event_info.get('data', {}).get('id', 'unknown')} "
                f"from partition {partition_id}"
            )

            success = await handler(body)

            if success:
                return True
            return False

        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse event body: {e}")
            return False
        except Exception as e:
            logger.error(f"Error processing event: {e}")
            return False

    async def receive_events(
        self,
        handler: Callable[[dict], Awaitable[bool]],
        max_events: Optional[int] = None,
        max_wait_time: float = 60.0,
    ) -> dict:
        if not self.client:
            await self.connect()

        if self.client is None:
            raise RuntimeError("Client is not connected. Call connect() first.")

        self.running = True
        events_received = 0
        events_acknowledged = 0
        errors: list[str] = []
        start_time = time.time()

        async def on_event(partition_context, event: Optional[EventData]):
            nonlocal events_received, events_acknowledged

            if event is None:
                logger.warning("No event received (timeout or empty partition)")
                return

            events_received += 1

            try:
                partition_id = partition_context.partition_id
                success = await self._process_event(partition_id, event, handler)

                if success:
                    await partition_context.update_checkpoint(event)
                    events_acknowledged += 1
                    logger.debug(f"Checkpointed event {event.sequence_number}")

            except Exception as e:
                error_msg = f"Error processing event: {e}"
                logger.error(error_msg)
                errors.append(error_msg)

            if max_events and events_received >= max_events:
                self.running = False

        try:
            async with self.client:

                async def receive_from_partition(partition_id: str):
                    if self.client is None:
                        return
                    try:
                        await self.client.receive(
                            on_event=on_event,
                            partition_id=partition_id,
                            max_wait_time=max_wait_time,
                        )
                    except Exception as e:
                        logger.error(
                            f"Error receiving from partition {partition_id}: {e}"
                        )
                        errors.append(str(e))

                partitions = await self.client.get_partition_ids()
                logger.info(f"Receiving from partitions: {partitions}")

                receive_tasks = [
                    asyncio.create_task(receive_from_partition(pid))
                    for pid in partitions
                ]

                await asyncio.wait_for(
                    asyncio.gather(*receive_tasks, return_exceptions=True),
                    timeout=self.timeout * 10,
                )

            elapsed = time.time() - start_time

            return {
                "success": True,
                "events_received": events_received,
                "events_acknowledged": events_acknowledged,
                "elapsed_time": elapsed,
                "errors": errors,
            }

        except asyncio.TimeoutError:
            logger.warning("Receive timeout reached")
            return {
                "success": True,
                "events_received": events_received,
                "events_acknowledged": events_acknowledged,
                "elapsed_time": time.time() - start_time,
                "errors": errors,
                "timeout": True,
            }
        except Exception as e:
            logger.error(f"Receive error: {e}")
            return {
                "success": False,
                "events_received": events_received,
                "events_acknowledged": events_acknowledged,
                "elapsed_time": time.time() - start_time,
                "error": str(e),
                "errors": errors,
            }
        finally:
            self.running = False

    async def receive_from_partition(
        self,
        partition_id: str,
        handler: Callable[[dict], Awaitable[bool]],
        offset: Optional[str] = None,
        max_events: Optional[int] = None,
    ) -> dict:
        if not self.client:
            await self.connect()

        if self.client is None:
            raise RuntimeError("Client is not connected. Call connect() first.")

        events_received = 0
        events_acknowledged = 0
        last_offset = offset

        async def on_event(partition_context, event: Optional[EventData]):
            nonlocal events_received, events_acknowledged, last_offset

            if event is None:
                return

            events_received += 1
            last_offset = str(event.offset)

            try:
                pid = partition_context.partition_id
                success = await self._process_event(pid, event, handler)

                if success:
                    await partition_context.update_checkpoint(event)
                    events_acknowledged += 1

            except Exception as e:
                logger.error(f"Error processing event: {e}")

            if max_events and events_received >= max_events:
                self.running = False

        try:
            starting_position = offset if offset else "-1"

            async with self.client:
                await self.client.receive(
                    on_event=on_event,
                    partition_id=partition_id,
                    starting_position=starting_position,
                    max_wait_time=self.timeout,
                )

            return {
                "success": True,
                "events_received": events_received,
                "events_acknowledged": events_acknowledged,
                "last_offset": last_offset,
            }

        except Exception as e:
            logger.error(f"Error receiving from partition: {e}")
            return {
                "success": False,
                "error": str(e),
            }


async def event_handler(event_data: dict) -> bool:
    logger.info(f"Processing event: {event_data}")
    event_type = event_data.get("type", "")

    if event_type == "critical":
        logger.warning("Critical event - simulating processing failure")
        return False

    return True


async def main():
    load_dotenv()

    connection_str = os.environ.get(
        "EVENT_HUB_CONNECTION_STR",
        "Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=<key_name>;SharedAccessKey=<key>",
    )
    eventhub_name = os.environ.get("EVENT_HUB_NAME", "my-event-hub")
    storage_conn_str = os.environ.get(
        "AZURE_STORAGE_CONNECTION_STR",
        "DefaultEndpointsProtocol=https;AccountName=<account>;AccountKey=<key>",
    )
    consumer_group = os.environ.get("EVENT_HUB_CONSUMER_GROUP", "$Default")
    container_name = os.environ.get("CHECKPOINT_CONTAINER_NAME", "checkpoints")

    receiver = EventHubReceiver(
        connection_str=connection_str,
        eventhub_name=eventhub_name,
        consumer_group=consumer_group,
        storage_conn_str=storage_conn_str,
        container_name=container_name,
        timeout=30.0,
        prefetch=100,
    )

    try:
        result = await receiver.receive_events(
            handler=event_handler,
            max_events=10,
            max_wait_time=60.0,
        )
        print(f"Receive result: {result}")

    finally:
        await receiver.close()


if __name__ == "__main__":
    asyncio.run(main())
