/**
 * Redis pub/sub listener for waitlist count updates.
 * Bridges pub/sub messages to WebSocket channels.
 */
import { createClient, RedisClientType } from 'redis';
import { registry } from '../ws/connection-registry';

export async function startWaitlistPubSubListener(redisUrl: string): Promise<() => void> {
  const subscriber = createClient({ url: redisUrl }) as RedisClientType;
  await subscriber.connect();

  // Subscribe to all waitlist count channels using pattern
  await subscriber.pSubscribe('waitlist:count:*', (message, channel) => {
    // channel = "waitlist:count:{examId}"
    // Convert to WS channel format: "waitlist.count.{examId}"
    const examId = channel.replace('waitlist:count:', '');
    const wsChannel = `waitlist.count.${examId}`;

    registry.sendToChannel(wsChannel, message);
  });

  console.log('[ws-fanout] Waitlist pub/sub listener started');

  return async () => {
    await subscriber.pUnsubscribe('waitlist:count:*');
    await subscriber.quit();
  };
}
