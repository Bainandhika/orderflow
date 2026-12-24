import { Kafka } from 'kafkajs';
import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';
import { processMessage } from './consumer.js';

const log = { info: data => console.log(JSON.stringify({ level: 'info', ...data })), warn: data => console.log(JSON.stringify({ level: 'warn', ...data })), error: data => console.log(JSON.stringify({ level: 'error', ...data })) };
const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const definition = protoLoader.loadSync('/proto/order/v1/order.proto', { keepCase: true, longs: String, defaults: true });
const { order: { v1: { OrderService } } } = grpc.loadPackageDefinition(definition);
const client = new OrderService(process.env.GRPC_TARGET || 'localhost:50051', grpc.credentials.createInsecure());
const invoke = (method, request) => new Promise((resolve, reject) => client[method](request, (err, value) => err ? reject(err) : resolve(value)));
const kafka = new Kafka({ clientId: 'notification-worker', brokers, retry: { initialRetryTime: 300, retries: 8 } });
const admin = kafka.admin();
await admin.connect();
await admin.createTopics({ waitForLeaders: true, topics: [
  { topic: 'order.created', numPartitions: 1, replicationFactor: 1 },
  { topic: 'order.created.dlq', numPartitions: 1, replicationFactor: 1 },
] });
await admin.disconnect();
const consumer = kafka.consumer({ groupId: 'notification-worker' });
const producer = kafka.producer();
await consumer.connect();
await producer.connect();
await consumer.subscribe({ topic: 'order.created', fromBeginning: true });
log.info({ event: 'worker_started', group_id: 'notification-worker' });
await consumer.run({ autoCommit: false, eachMessage: async ({ topic, partition, message, heartbeat }) => {
  await processMessage({ message, topic, partition, heartbeat,
    getOrder: id => invoke('GetOrder', { id }), markNotified: id => invoke('MarkNotified', { id }),
    publishDLQ: event => producer.send({ topic: 'order.created.dlq', messages: [event] }),
    commit: (t, p, offset) => consumer.commitOffsets([{ topic: t, partition: p, offset: (BigInt(offset) + 1n).toString() }]), log });
} });
