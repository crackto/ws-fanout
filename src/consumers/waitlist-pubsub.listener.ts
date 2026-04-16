/**
 * Redis pub/sub listener for waitlist count updates.
 * Bridges pub/sub messages to WebSocket channels.
 */
import { createClient, RedisClientType } from 'redis';
import { registry } from '../ws/connection-registry';

export async function startWaitlistPubSubListener(redisUrl: string): Promise<() => void> {
  const subscriber = createClient({ 
    url: redisUrl,
    socket: {
      reconnectStrategy: (retries: number) => {
        if (retries > 5) {
          console.error('[waitlist-pubsub] Max reconnection attempts reached');
          return false;
        }
        const delay = Math.min(retries * 1000, 5000);
        console.log(`[waitlist-pubsub] Reconnecting in ${delay}ms (attempt ${retries}/5)`);
        return delay;
      },
    },
  }) as RedisClientType;

  subscriber.on('error', (err) => {
    console.error('[waitlist-pubsub] Redis error:', err.message);
    // Don't crash - just log the error
  });

  subscriber.on('reconnecting', () => {
    console.log('[waitlist-pubsub] Attempting to reconnect to Redis');
  });

  subscriber.on('end', () => {
    console.log('[waitlist-pubsub] Redis connection closed');
  });

  try {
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
  } catch (err) {
    console.error('[waitlist-pubsub] Failed to start:', err);
    console.error('[waitlist-pubsub] Continuing without pub/sub - waitlist updates will not work');
  }

  return async () => {
    try {
      await subscriber.pUnsubscribe('waitlist:count:*');
      await subscriber.quit();
    } catch (err) {
      console.error('[waitlist-pubsub] Error during shutdown:', err);
    }
  };
}
