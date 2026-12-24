import test from 'node:test';
import assert from 'node:assert/strict';
import { processMessage } from '../src/consumer.js';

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
