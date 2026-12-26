import { randomUUID } from 'node:crypto';
import { Kafka } from 'kafkajs';

const DLQ_TOPIC = 'order.created.dlq';
const ORDER_TOPIC = 'order.created';
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

export function parseArgs(args) {
  if (args.length === 0) return { orderId: null };
  if (args.length === 2 && args[0] === '--order-id' && UUID.test(args[1])) return { orderId: args[1] };
  throw new Error('Usage: npm run replay-dlq [-- --order-id <uuid>]');
}

export function parseDLQPayload(value) {
  let payload;
  try { payload = JSON.parse(value.toString()); } catch { throw new Error('DLQ value is not valid JSON'); }
  const original = payload?.original;
  if (!original || typeof original !== 'object' || Array.isArray(original) || typeof original.order_id !== 'string' || !UUID.test(original.order_id)) {
    throw new Error('DLQ value has no valid original.order_id');
  }
  return { orderId: original.order_id, original };
}

export function matchesOrderId(record, orderId) {
  return orderId === null || record.orderId.toLowerCase() === orderId.toLowerCase();
}

export async function replayDLQ({ brokers, orderId = null, onReplay = () => {}, createKafka = opts => new Kafka(opts) }) {
  const kafka = createKafka({ clientId: 'orderflow-dlq-replay', brokers });
  const admin = kafka.admin();
  let adminConnected = false;
  let consumer;
  let consumerConnected = false;
  let producer;
  let producerConnected = false;
  try {
    await admin.connect();
    adminConnected = true;
    const offsets = await admin.fetchTopicOffsets(DLQ_TOPIC);
    const ends = new Map(offsets.map(({ partition, low, high }) => [partition, { low: BigInt(low), high: BigInt(high) }]));
    const remaining = new Set([...ends].filter(([, range]) => range.high > range.low).map(([partition]) => partition));
    if (remaining.size === 0) return { scanned: 0, replayed: 0 };

    consumer = kafka.consumer({ groupId: `orderflow-dlq-replay-${randomUUID()}` });
    producer = kafka.producer();
    await consumer.connect();
    consumerConnected = true;
    await producer.connect();
    producerConnected = true;
    await consumer.subscribe({ topic: DLQ_TOPIC, fromBeginning: true });

    let scanned = 0;
    let replayed = 0;
    let resolveFinished;
    let rejectFinished;
    const finished = new Promise((resolve, reject) => { resolveFinished = resolve; rejectFinished = reject; });
    await consumer.run({ autoCommit: false, eachMessage: async ({ partition, message }) => {
      try {
        const range = ends.get(partition);
        if (!range || remaining.has(partition) === false) return;
        if (BigInt(message.offset) >= range.high) { remaining.delete(partition); if (remaining.size === 0) resolveFinished(); return; }
        scanned++;
        const record = parseDLQPayload(message.value);
        if (matchesOrderId(record, orderId)) {
          await producer.send({ topic: ORDER_TOPIC, messages: [{ key: record.orderId, value: JSON.stringify(record.original) }] });
          replayed++;
          onReplay(record.orderId);
        }
        if (BigInt(message.offset) + 1n >= range.high) {
          remaining.delete(partition);
          if (remaining.size === 0) resolveFinished();
        }
      } catch (error) {
        rejectFinished(error);
        setImmediate(() => consumer.stop().catch(() => {}));
      }
    } });
    await finished;
    return { scanned, replayed };
  } finally {
    if (consumerConnected) { await consumer.stop().catch(() => {}); await consumer.disconnect().catch(() => {}); }
    if (producerConnected) await producer.disconnect().catch(() => {});
    if (adminConnected) await admin.disconnect().catch(() => {});
  }
}
