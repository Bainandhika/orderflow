import test from 'node:test';
import assert from 'node:assert/strict';
import { processMessage } from '../src/consumer.js';
import { matchesOrderId, parseArgs, parseDLQPayload } from '../src/dlq-replay.js';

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
  const record = parseDLQPayload(Buffer.from(JSON.stringify({ original: { order_id: id, amount: 23, created_at: '2026-12-25T00:00:00Z' }, attempts: 3 })));
  assert.equal(record.orderId, id);
  assert.equal(matchesOrderId(record, id.toUpperCase()), true);
  assert.equal(matchesOrderId(record, '550e8400-e29b-41d4-a716-446655440000'), false);
  assert.equal(matchesOrderId(record, null), true);
  assert.deepEqual(parseArgs([]), { orderId: null });
  assert.deepEqual(parseArgs(['--order-id', id]), { orderId: id });
  assert.throws(() => parseArgs(['--order-id', 'bad']), /Usage:/);
});
