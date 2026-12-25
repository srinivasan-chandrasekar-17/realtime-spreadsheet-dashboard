import 'dotenv/config';
import { Kafka, logLevel } from 'kafkajs';

const DEFAULT_BROKERS = 'localhost:19092';

export function createKafkaClient(clientId = 'rsd-workers'): Kafka {
  const brokers = (process.env.KAFKA_BROKERS ?? DEFAULT_BROKERS)
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);

  return new Kafka({
    clientId,
    brokers,
    logLevel: logLevel.WARN,
    retry: {
      initialRetryTime: 100,
      retries: 5,
    },
  });
}
