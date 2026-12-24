export async function processMessage({ message, topic, partition, heartbeat, getOrder, markNotified, publishDLQ, commit, log, sleep = ms => new Promise(resolve => setTimeout(resolve, ms)) }) {
  const orderId = message.key?.toString();
  const original = message.value?.toString() ?? '';
  let lastError;
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      log.info({ event: 'message_received', order_id: orderId, attempt });
      const order = await getOrder(orderId);
      log.info({ event: 'notification_simulated', order_id: orderId, status: order.status, amount: order.amount });
      await markNotified(orderId);
      await commit(topic, partition, message.offset);
      return 'processed';
    } catch (error) {
      lastError = error;
      log.warn({ event: 'processing_retry', order_id: orderId, attempt, error: error.message });
      if (attempt < 3) { await sleep(150 * attempt); await heartbeat(); }
    }
  }
  await publishDLQ({ key: message.key, value: JSON.stringify({ original: original ? JSON.parse(original) : null, error: lastError.message, attempts: 3, failed_at: new Date().toISOString() }) });
  log.error({ event: 'message_sent_to_dlq', order_id: orderId, attempts: 3, error: lastError.message });
  await commit(topic, partition, message.offset);
  return 'dlq';
}
