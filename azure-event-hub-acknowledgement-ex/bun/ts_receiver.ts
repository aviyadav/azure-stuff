import "@azure/event-hubs"; // ensure module is loaded
import {
  EventHubConsumerClient,
  CloseReason,
  PartitionContext,
  ReceivedEventData,
  earliestEventPosition,
} from "@azure/event-hubs";
import { BlobCheckpointStore } from "@azure/eventhubs-checkpointstore-blob";
import { ContainerClient } from "@azure/storage-blob";

interface EventHubReceiverConfig {
  connectionStr: string;
  eventHubName: string;
  consumerGroup: string;
  storageConnStr?: string;
  containerName?: string;
  timeout?: number;
  maxRetries?: number;
  prefetch?: number;
}

interface ReceiveResult {
  success: boolean;
  eventsReceived: number;
  eventsAcknowledged: number;
  elapsedTime: number;
  errors: string[];
  timeout?: boolean;
  error?: string;
}

interface EventPayload {
  id: string;
  type: string;
  data: Record<string, unknown>;
  timestamp: string;
}

type EventHandler = (event: EventPayload) => Promise<boolean>;

class EventHubReceiver {
  private client: EventHubConsumerClient;
  private checkpointStore?: BlobCheckpointStore;
  private timeout: number;
  private prefetch: number;
  private running: boolean = false;

  constructor(config: EventHubReceiverConfig) {
    this.timeout = config.timeout ?? 30;
    this.prefetch = config.prefetch ?? 100;

    if (config.storageConnStr && config.containerName) {
      const containerClient = new ContainerClient(
        config.storageConnStr,
        config.containerName,
      );
      this.checkpointStore = new BlobCheckpointStore(containerClient);
    }

    // When a checkpointStore is provided the constructor overload is:
    //   (consumerGroup, connectionString, eventHubName, checkpointStore, options?)
    // When it is absent the overload is:
    //   (consumerGroup, connectionString, eventHubName, options?)
    if (this.checkpointStore) {
      this.client = new EventHubConsumerClient(
        config.consumerGroup,
        config.connectionStr,
        config.eventHubName,
        this.checkpointStore,
      );
    } else {
      this.client = new EventHubConsumerClient(
        config.consumerGroup,
        config.connectionStr,
        config.eventHubName,
      );
    }
  }

  /**
   * Parses a received event's body and invokes the user-supplied handler.
   * Returns true when the handler signals successful processing.
   */
  private async processEvent(
    event: ReceivedEventData,
    context: PartitionContext,
    handler: EventHandler,
  ): Promise<boolean> {
    try {
      // event.body may already be a parsed object when the SDK deserialises
      // the AMQP message; fall back to JSON.parse only when it is a string.
      const raw = event.body;
      const body: EventPayload =
        typeof raw === "string"
          ? (JSON.parse(raw) as EventPayload)
          : (raw as EventPayload);

      console.log(
        `Received event: ${body.id ?? "unknown"} from partition ${context.partitionId} ` +
          `(seq=${event.sequenceNumber}, offset=${event.offset}, ` +
          `enqueuedAt=${event.enqueuedTimeUtc.toISOString()})`,
      );

      const success = await handler(body);
      return success;
    } catch (error) {
      const err = error as Error;
      console.error(`Error processing event: ${err.message}`);
      return false;
    }
  }

  /**
   * Subscribes to all partitions and processes up to `maxEvents` events
   * within `maxWaitTime` seconds.  Checkpoints each successfully handled event.
   */
  async receiveEvents(
    handler: EventHandler,
    maxEvents?: number,
    maxWaitTime: number = 60,
  ): Promise<ReceiveResult> {
    this.running = true;
    let eventsReceived = 0;
    let eventsAcknowledged = 0;
    const errors: string[] = [];
    const startTime = Date.now();

    const subscription = this.client.subscribe(
      {
        processInitialize: async (context: PartitionContext) => {
          console.log(`Subscribed to partition: ${context.partitionId}`);
        },

        // v6 signature: (events, context) — events comes first.
        processEvents: async (
          events: ReceivedEventData[],
          context: PartitionContext,
        ) => {
          if (!this.running) return;

          for (const event of events) {
            eventsReceived++;

            try {
              const success = await this.processEvent(event, context, handler);

              if (success) {
                await context.updateCheckpoint(event);
                eventsAcknowledged++;
                console.log(
                  `Checkpointed event seq=${event.sequenceNumber} on partition ${context.partitionId}`,
                );
              }
            } catch (error) {
              const err = error as Error;
              console.error(`Error processing event: ${err.message}`);
              errors.push(err.message);
            }

            if (maxEvents !== undefined && eventsReceived >= maxEvents) {
              this.running = false;
              break;
            }
          }
        },

        // v6 signature: (error, context) — error comes first.
        processError: async (error: Error, context: PartitionContext) => {
          console.error(`Error on partition ${context.partitionId}:`, error);
          errors.push(error.message);
        },

        // v6 signature: (reason, context) — reason comes first.
        processClose: async (
          reason: CloseReason,
          context: PartitionContext,
        ) => {
          console.log(`Closed partition ${context.partitionId}: ${reason}`);
        },
      },
      {
        // prefetchCount belongs in SubscribeOptions, not in the client constructor.
        prefetchCount: this.prefetch,
        maxWaitTimeInSeconds: maxWaitTime,
      },
    );

    try {
      await new Promise<void>((resolve) => {
        const checkInterval = setInterval(() => {
          if (
            !this.running ||
            (maxEvents !== undefined && eventsReceived >= maxEvents)
          ) {
            clearInterval(checkInterval);
            resolve();
          }
        }, 1000);

        // Hard wall-clock timeout — clears the polling interval first so only
        // one path calls resolve().
        setTimeout(() => {
          clearInterval(checkInterval);
          resolve();
        }, this.timeout * 1000);
      });
    } catch (error) {
      const err = error as Error;
      return {
        success: false,
        eventsReceived,
        eventsAcknowledged,
        elapsedTime: (Date.now() - startTime) / 1000,
        errors,
        error: err.message,
      };
    } finally {
      await subscription.close();
    }

    return {
      success: true,
      eventsReceived,
      eventsAcknowledged,
      elapsedTime: (Date.now() - startTime) / 1000,
      errors,
    };
  }

  /**
   * Subscribes to a single partition, starting from `offset` if supplied or
   * from the beginning of the stream otherwise.
   */
  async receiveFromPartition(
    partitionId: string,
    handler: EventHandler,
    offset?: string,
    maxEvents?: number,
  ): Promise<ReceiveResult> {
    let eventsReceived = 0;
    let eventsAcknowledged = 0;
    const errors: string[] = [];
    const startTime = Date.now();

    // EventPosition requires a typed object — use the SDK helper for earliest
    // or build an offset-based position when a specific offset is requested.
    const startPosition =
      offset !== undefined
        ? { offset, isInclusive: false }
        : earliestEventPosition;

    const subscription = this.client.subscribe(
      partitionId,
      {
        processInitialize: async (context: PartitionContext) => {
          console.log(`Subscribed to partition: ${context.partitionId}`);
        },

        processEvents: async (
          events: ReceivedEventData[],
          context: PartitionContext,
        ) => {
          for (const event of events) {
            eventsReceived++;

            try {
              const success = await this.processEvent(event, context, handler);

              if (success) {
                await context.updateCheckpoint(event);
                eventsAcknowledged++;
              }
            } catch (error) {
              const err = error as Error;
              errors.push(err.message);
            }

            if (maxEvents !== undefined && eventsReceived >= maxEvents) {
              break;
            }
          }
        },

        processError: async (error: Error, context: PartitionContext) => {
          console.error(`Error on partition ${context.partitionId}:`, error);
          errors.push(error.message);
        },

        processClose: async (
          reason: CloseReason,
          context: PartitionContext,
        ) => {
          console.log(`Closed partition ${context.partitionId}: ${reason}`);
        },
      },
      {
        startPosition,
        prefetchCount: this.prefetch,
        maxWaitTimeInSeconds: this.timeout,
      },
    );

    try {
      await new Promise<void>((resolve) => {
        setTimeout(resolve, this.timeout * 1000);
      });
    } catch (error) {
      const err = error as Error;
      return {
        success: false,
        eventsReceived,
        eventsAcknowledged,
        elapsedTime: (Date.now() - startTime) / 1000,
        errors,
        error: err.message,
      };
    } finally {
      await subscription.close();
    }

    return {
      success: true,
      eventsReceived,
      eventsAcknowledged,
      elapsedTime: (Date.now() - startTime) / 1000,
      errors,
    };
  }

  async getPartitionIds(): Promise<string[]> {
    return this.client.getPartitionIds();
  }

  async close(): Promise<void> {
    this.running = false;
    await this.client.close();
  }
}

async function eventHandler(event: EventPayload): Promise<boolean> {
  console.log(`Processing event: ${event.id}`);

  if (event.type === "critical") {
    console.warn("Critical event - simulating processing failure");
    return false;
  }

  return true;
}

async function main(): Promise<void> {
  const connectionStr = process.env.EVENT_HUB_CONNECTION_STR;
  const eventHubName = process.env.EVENT_HUB_NAME;
  const storageConnStr = process.env.AZURE_STORAGE_CONNECTION_STR;
  const containerName =
    process.env.AZURE_STORAGE_CONTAINER_NAME ?? "checkpoints";

  if (!connectionStr) {
    throw new Error("Missing required env var: EVENT_HUB_CONNECTION_STR");
  }
  if (!eventHubName) {
    throw new Error("Missing required env var: EVENT_HUB_NAME");
  }
  if (!storageConnStr) {
    throw new Error("Missing required env var: AZURE_STORAGE_CONNECTION_STR");
  }

  const receiver = new EventHubReceiver({
    connectionStr,
    eventHubName,
    consumerGroup: EventHubConsumerClient.defaultConsumerGroupName,
    storageConnStr,
    containerName,
    timeout: 30,
    prefetch: 100,
  });

  try {
    const result = await receiver.receiveEvents(eventHandler, 10, 60);
    console.log("Receive result:", result);
  } finally {
    await receiver.close();
  }
}

main().catch(console.error);
