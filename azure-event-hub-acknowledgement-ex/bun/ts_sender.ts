import {
  EventData,
  EventDataBatch,
  EventHubProducerClient,
} from "@azure/event-hubs";

interface EventHubConfig {
  connectionStr: string;
  eventHubName: string;
  timeout?: number;
  maxRetries?: number;
}

interface SendResult {
  success: boolean;
  eventsSent: number;
  elapsedTime: number;
  partitionKey?: string;
  attempt: number;
  error?: string;
}

interface EventPayload {
  id: string;
  type: string;
  data: Record<string, unknown>;
  timestamp: string;
}

class EventHubSender {
  private client: EventHubProducerClient;
  private timeout: number;
  private maxRetries: number;

  constructor(config: EventHubConfig) {
    this.timeout = config.timeout ?? 30;
    this.maxRetries = config.maxRetries ?? 3;

    this.client = new EventHubProducerClient(
      config.connectionStr,
      config.eventHubName,
    );
  }

  /**
   * Splits a list of EventData into batches that fit within the Event Hub
   * message-size limit, then sends each batch sequentially.
   * Returns the total number of events successfully enqueued.
   */
  private async sendAllBatches(
    events: EventData[],
    partitionKey?: string,
  ): Promise<number> {
    let totalSent = 0;
    let currentBatch: EventDataBatch = await this.client.createBatch({
      partitionKey,
    });

    for (const event of events) {
      const fits = currentBatch.tryAdd(event);

      if (!fits) {
        // The current batch is full — flush it before starting a new one.
        if (currentBatch.count > 0) {
          await this.client.sendBatch(currentBatch);
          totalSent += currentBatch.count;
        }

        // Start a fresh batch and add the event that didn't fit.
        currentBatch = await this.client.createBatch({ partitionKey });

        if (!currentBatch.tryAdd(event)) {
          // The single event is larger than the maximum batch size — skip it
          // and surface a clear warning instead of looping forever.
          console.warn(
            `Event with id "${(event as EventPayload & EventData).properties?.["id"] ?? "unknown"}" exceeds the maximum batch size and will be skipped.`,
          );
        }
      }
    }

    // Flush the last (possibly only) batch.
    if (currentBatch.count > 0) {
      await this.client.sendBatch(currentBatch);
      totalSent += currentBatch.count;
    }

    return totalSent;
  }

  private async sendWithRetry(
    events: EventData[],
    partitionKey?: string,
    attempt: number = 1,
  ): Promise<SendResult> {
    const startTime = Date.now();

    try {
      const totalSent = await this.sendAllBatches(events, partitionKey);
      const elapsedTime = (Date.now() - startTime) / 1000;

      return {
        success: true,
        eventsSent: totalSent,
        elapsedTime,
        partitionKey,
        attempt,
      };
    } catch (error) {
      const err = error as Error & { code?: number };

      if (attempt < this.maxRetries) {
        const waitTime = Math.min(Math.pow(2, attempt) * 1000, 10000);
        console.log(
          `Retry attempt ${attempt + 1}/${this.maxRetries} after ${waitTime}ms — reason: ${err.message}`,
        );

        await new Promise<void>((resolve) => setTimeout(resolve, waitTime));
        return this.sendWithRetry(events, partitionKey, attempt + 1);
      }

      return {
        success: false,
        eventsSent: 0,
        elapsedTime: (Date.now() - startTime) / 1000,
        partitionKey,
        attempt,
        error: err.message || String(error),
      };
    }
  }

  async sendEvents(
    events: EventPayload[],
    partitionKey?: string,
  ): Promise<SendResult> {
    const eventDataList: EventData[] = events.map((event) => ({
      body: JSON.stringify(event),
      contentType: "application/json",
      properties: {
        timestamp: new Date().toISOString(),
        eventType: event.type,
        id: event.id,
      },
    }));

    // Race the actual send against a hard timeout so the caller never hangs
    // indefinitely. The timer is stored so it can be cancelled on success,
    // preventing the Node.js process from staying alive unnecessarily.
    let timeoutHandle: ReturnType<typeof setTimeout> | undefined;

    const timeoutPromise = new Promise<never>((_, reject) => {
      timeoutHandle = setTimeout(
        () => reject(new Error("Send timeout")),
        this.timeout * 1000,
      );
    });

    try {
      const result = await Promise.race([
        this.sendWithRetry(eventDataList, partitionKey),
        timeoutPromise,
      ]);
      return result;
    } catch (error) {
      const err = error as Error;
      return {
        success: false,
        eventsSent: 0,
        elapsedTime: this.timeout,
        partitionKey,
        attempt: this.maxRetries,
        error: err.message,
      };
    } finally {
      // Always cancel the timeout so the process can exit cleanly.
      clearTimeout(timeoutHandle);
    }
  }

  async sendSingleEvent(
    event: EventPayload,
    partitionKey?: string,
  ): Promise<SendResult> {
    return this.sendEvents([event], partitionKey);
  }

  async close(): Promise<void> {
    await this.client.close();
  }
}

async function main(): Promise<void> {
  const connectionStr = process.env.EVENT_HUB_CONNECTION_STR;
  const eventHubName = process.env.EVENT_HUB_NAME;

  if (!connectionStr) {
    throw new Error("Missing required env var: EVENT_HUB_CONNECTION_STR");
  }
  if (!eventHubName) {
    throw new Error("Missing required env var: EVENT_HUB_NAME");
  }

  const sender = new EventHubSender({
    connectionStr,
    eventHubName,
    timeout: 30,
    maxRetries: 3,
  });

  try {
    const testEvents: EventPayload[] = [
      {
        id: "evt-001",
        type: "user_created",
        data: { userId: "123", name: "John Doe" },
        timestamp: new Date().toISOString(),
      },
      {
        id: "evt-002",
        type: "order_placed",
        data: { orderId: "456", amount: 99.99 },
        timestamp: new Date().toISOString(),
      },
    ];

    const result = await sender.sendEvents(testEvents, "user-123");
    console.log("Send result:", result);

    const singleResult = await sender.sendSingleEvent(
      {
        id: "evt-003",
        type: "test",
        data: { message: "Hello Event Hub" },
        timestamp: new Date().toISOString(),
      },
      "test-key",
    );
    console.log("Single event result:", singleResult);
  } finally {
    await sender.close();
  }
}

main().catch(console.error);
