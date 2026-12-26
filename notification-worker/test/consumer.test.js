import test from 'node:test';
import assert from 'node:assert/strict';
import { processMessage } from '../src/consumer.js';
import { matchesOrderId, parseArgs, parseDLQPayload, replayDLQ } from '../src/dlq-replay.js';

const setup = () => ({ message: { key: Buffer.from('id-1'), value: Buffer.from('{"order_id":"id-1"}'), offset: '8' }, topic: 'order.created', partition: 0, heartbeat: async () => {}, getOrder: async () => ({ status: 'created', amount: 12 }), markNotified: async () => {}, publishDLQ: async () => {}, commit: async () => {}, log: { info() {}, warn() {}, error() {} }, sleep: async () => {} });

test('retries transient failure then succeeds and commits', async () => {
  const deps = setup(); let calls = 0; const offsets = [];
  deps.getOrder = async () => { if (++calls === 1) throw new Error('temporary'); return { status: 'created', amount: 12 }; };
  deps.commit = async (...args) => offsets.push(args);
  assert.equal(await processMessage(deps), 'processed');
  assert.equal(calls, 2); assert.equal(offsets.length, 1);
});

test('after three failures publishes original event to DLQ then commits next offset', async () => {
  const deps = setup(); const dead = []; const offsets = [];
  deps.getOrder = async () => { throw new Error('unavailable'); };
  deps.publishDLQ = async event => dead.push(event); deps.commit = async (...args) => offsets.push(args);
  assert.equal(await processMessage(deps), 'dlq');
  assert.equal(dead.length, 1); assert.equal(JSON.parse(dead[0].value).attempts, 3);
  assert.deepEqual(offsets, [['order.created', 0, '8']]);
});

test('does not commit when processing and DLQ publish both fail', async () => {
  const deps = setup(); let commits = 0;
  deps.getOrder = async () => { throw new Error('unavailable'); };
  deps.publishDLQ = async () => { throw new Error('broker unavailable'); }; deps.commit = async () => { commits++; };
  await assert.rejects(processMessage(deps), /broker unavailable/);
  assert.equal(commits, 0);
});

test('parses original DLQ event and matches optional order ID case-insensitively', () => {
  const id = 'f47ac10b-58cc-4372-a567-0e02b2c3d479';
  const original = { order_id: id, amount: 23, created_at: '2026-12-25T00:00:00Z' };
  const record = parseDLQPayload(Buffer.from(JSON.stringify({ original, attempts: 3 })));
  assert.equal(record.orderId, id);
  assert.deepEqual(record.original, original);
  assert.equal(matchesOrderId(record, id.toUpperCase()), true);
  assert.equal(matchesOrderId(record, '550e8400-e29b-41d4-a716-446655440000'), false);
  assert.equal(matchesOrderId(record, null), true);
  assert.deepEqual(parseArgs([]), { orderId: null });
  assert.deepEqual(parseArgs(['--order-id', id]), { orderId: id });
});

test('parseArgs rejects invalid CLI arguments', () => {
  for (const args of [
    ['--order-id'],
    ['--order-id', 'not-a-uuid'],
    ['--unknown', 'f47ac10b-58cc-4372-a567-0e02b2c3d479'],
    ['--order-id', 'f47ac10b-58cc-4372-a567-0e02b2c3d479', 'extra'],
  ]) {
    assert.throws(() => parseArgs(args), /Usage:/);
  }
});

test('parseDLQPayload rejects invalid JSON and missing or malformed original.order_id', () => {
  assert.throws(() => parseDLQPayload(Buffer.from('{invalid')), /not valid JSON/);
  for (const body of [
    {},
    { original: null },
    { original: 'string' },
    { original: [] },
    { original: { amount: 1 } },
    { original: { order_id: 123 } },
    { original: { order_id: 'not-a-uuid' } },
  ]) {
    assert.throws(() => parseDLQPayload(Buffer.from(JSON.stringify(body))), /original\.order_id/);
  }
});

function makeFakeKafka({ offsets = [], messages = [], sendErr = null, fetchErr = null } = {}) {
  const calls = [];
  const sent = [];
  let subscribed = null;
  let kafkaOpts = null;
  const createKafka = opts => {
    kafkaOpts = opts;
    return {
      admin: () => ({
        connect: async () => { calls.push('admin.connect'); },
        fetchTopicOffsets: async topic => {
          calls.push(`admin.fetchTopicOffsets:${topic}`);
          if (fetchErr) throw fetchErr;
          return offsets;
        },
        disconnect: async () => { calls.push('admin.disconnect'); },
      }),
      consumer: ({ groupId }) => ({
        connect: async () => { calls.push(`consumer.connect:${groupId.startsWith('orderflow-dlq-replay-')}`); },
        subscribe: async opts => { subscribed = opts; calls.push('consumer.subscribe'); },
        run: async ({ autoCommit, eachMessage }) => {
          calls.push(`consumer.run:autoCommit=${autoCommit}`);
          queueMicrotask(async () => {
            for (const item of messages) {
              await eachMessage(item);
            }
          });
        },
        stop: async () => { calls.push('consumer.stop'); },
        disconnect: async () => { calls.push('consumer.disconnect'); },
      }),
      producer: () => ({
        connect: async () => { calls.push('producer.connect'); },
        send: async payload => {
          calls.push('producer.send');
          if (sendErr) throw sendErr;
          sent.push(payload);
        },
        disconnect: async () => { calls.push('producer.disconnect'); },
      }),
    };
  };
  return { createKafka, calls, sent, getSubscribed: () => subscribed, getKafkaOpts: () => kafkaOpts };
}

test('replayDLQ exits cleanly when DLQ has no messages', async () => {
  const fake = makeFakeKafka({ offsets: [{ partition: 0, low: '3', high: '3' }] });
  const result = await replayDLQ({ brokers: ['kafka:9092'], createKafka: fake.createKafka });
  assert.deepEqual(result, { scanned: 0, replayed: 0 });
  assert.deepEqual(fake.getKafkaOpts(), { clientId: 'orderflow-dlq-replay', brokers: ['kafka:9092'] });
  assert.deepEqual(fake.calls, ['admin.connect', 'admin.fetchTopicOffsets:order.created.dlq', 'admin.disconnect']);
});

test('replayDLQ replays all records, respects end offset snapshot, and disconnects cleanly', async () => {
  const id1 = 'f47ac10b-58cc-4372-a567-0e02b2c3d479';
  const id2 = '550e8400-e29b-41d4-a716-446655440000';
  const orig1 = { order_id: id1, amount: 10, created_at: '2026-12-26T00:00:00Z' };
  const orig2 = { order_id: id2, amount: 20, created_at: '2026-12-26T00:01:00Z' };
  const fake = makeFakeKafka({
    offsets: [
      { partition: 0, low: '0', high: '2' },
      { partition: 1, low: '0', high: '1' },
    ],
    messages: [
      { partition: 9, message: { offset: '0', value: Buffer.from('{}') } },
      { partition: 0, message: { offset: '0', value: Buffer.from(JSON.stringify({ original: orig1 })) } },
      { partition: 0, message: { offset: '1', value: Buffer.from(JSON.stringify({ original: orig2 })) } },
      { partition: 1, message: { offset: '1', value: Buffer.from(JSON.stringify({ original: orig2 })) } },
    ],
  });
  const replayed = [];
  const result = await replayDLQ({
    brokers: ['kafka:9092'],
    onReplay: id => replayed.push(id),
    createKafka: fake.createKafka,
  });
  assert.deepEqual(result, { scanned: 2, replayed: 2 });
  assert.deepEqual(replayed, [id1, id2]);
  assert.deepEqual(fake.getSubscribed(), { topic: 'order.created.dlq', fromBeginning: true });
  assert.deepEqual(fake.sent, [
    { topic: 'order.created', messages: [{ key: id1, value: JSON.stringify(orig1) }] },
    { topic: 'order.created', messages: [{ key: id2, value: JSON.stringify(orig2) }] },
  ]);
  assert.equal(fake.calls.includes('consumer.connect:true'), true);
  assert.equal(fake.calls.includes('consumer.run:autoCommit=false'), true);
  assert.equal(fake.calls.includes('consumer.stop'), true);
  assert.equal(fake.calls.includes('consumer.disconnect'), true);
  assert.equal(fake.calls.includes('producer.disconnect'), true);
  assert.equal(fake.calls.includes('admin.disconnect'), true);
});

test('replayDLQ filters by orderId case-insensitively', async () => {
  const id1 = 'f47ac10b-58cc-4372-a567-0e02b2c3d479';
  const id2 = '550e8400-e29b-41d4-a716-446655440000';
  const orig1 = { order_id: id1, amount: 10 };
  const orig2 = { order_id: id2, amount: 20 };
  const fake = makeFakeKafka({
    offsets: [{ partition: 0, low: '0', high: '2' }],
    messages: [
      { partition: 0, message: { offset: '0', value: Buffer.from(JSON.stringify({ original: orig1 })) } },
      { partition: 0, message: { offset: '1', value: Buffer.from(JSON.stringify({ original: orig2 })) } },
    ],
  });
  const result = await replayDLQ({ brokers: ['kafka:9092'], orderId: id2.toUpperCase(), createKafka: fake.createKafka });
  assert.deepEqual(result, { scanned: 2, replayed: 1 });
  assert.deepEqual(fake.sent, [{ topic: 'order.created', messages: [{ key: id2, value: JSON.stringify(orig2) }] }]);
});

test('replayDLQ rejects invalid payload and disconnects all clients', async () => {
  const fake = makeFakeKafka({
    offsets: [{ partition: 0, low: '0', high: '1' }],
    messages: [{ partition: 0, message: { offset: '0', value: Buffer.from('{bad-json') } }],
  });
  await assert.rejects(
    replayDLQ({ brokers: ['kafka:9092'], createKafka: fake.createKafka }),
    /not valid JSON/,
  );
  assert.equal(fake.calls.includes('consumer.stop'), true);
  assert.equal(fake.calls.includes('consumer.disconnect'), true);
  assert.equal(fake.calls.includes('producer.disconnect'), true);
  assert.equal(fake.calls.includes('admin.disconnect'), true);
});

test('replayDLQ rejects on publish error and disconnects all clients', async () => {
  const id1 = 'f47ac10b-58cc-4372-a567-0e02b2c3d479';
  const fake = makeFakeKafka({
    offsets: [{ partition: 0, low: '0', high: '1' }],
    messages: [{ partition: 0, message: { offset: '0', value: Buffer.from(JSON.stringify({ original: { order_id: id1, amount: 5 } })) } }],
    sendErr: new Error('publish failed'),
  });
  await assert.rejects(
    replayDLQ({ brokers: ['kafka:9092'], createKafka: fake.createKafka }),
    /publish failed/,
  );
  assert.equal(fake.calls.includes('consumer.stop'), true);
  assert.equal(fake.calls.includes('consumer.disconnect'), true);
  assert.equal(fake.calls.includes('producer.disconnect'), true);
  assert.equal(fake.calls.includes('admin.disconnect'), true);
});

test('replayDLQ disconnects admin when fetching offsets fails', async () => {
  const fake = makeFakeKafka({ fetchErr: new Error('kafka down') });
  await assert.rejects(
    replayDLQ({ brokers: ['kafka:9092'], createKafka: fake.createKafka }),
    /kafka down/,
  );
  assert.deepEqual(fake.calls, ['admin.connect', 'admin.fetchTopicOffsets:order.created.dlq', 'admin.disconnect']);
});
