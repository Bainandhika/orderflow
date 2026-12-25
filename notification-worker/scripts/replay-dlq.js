import { parseArgs, replayDLQ } from '../src/dlq-replay.js';

let options;
try {
  options = parseArgs(process.argv.slice(2));
} catch (error) {
  console.error(error.message);
  process.exitCode = 2;
}

if (options) {
  try {
    const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
    const result = await replayDLQ({ brokers, ...options, onReplay: orderId => console.log(`replayed order_id=${orderId}`) });
    console.log(`scanned=${result.scanned} replayed=${result.replayed}`);
  } catch (error) {
    console.error(`DLQ replay failed: ${error.message}`);
    process.exitCode = 1;
  }
}
