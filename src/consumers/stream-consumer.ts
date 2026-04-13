/**
 * Generic Redis Streams consumer for the ws-fanout service.
 * Handles events from user-events, content-events, and assessment-events,
 * routing them to the appropriate WebSocket channels.
 */
import { RedisClientType } from 'redis';
import { registry } from '../ws/connection-registry';
import { metrics } from '../metrics/prometheus';

const BLOCK_MS = 5000;
const DEDUPE_PREFIX = 'consumed:ws-fanout';
const DEDUPE_TTL = 7 * 24 * 60 * 60;

interface StreamConsumerConfig {
  stream: string;
  group: string;
  handlers: Record<string, (message: Record<string, string>) => void>;
}

export async function startStreamConsumer(
  redis: RedisClientType,
  config: StreamConsumerConfig,
): Promise<() => void> {
  const consumer = `ws-fanout-${process.pid}`;
  let running = true;

  // Ensure group
  try {
    await redis.xGroupCreate(config.stream, config.group, '0', { MKSTREAM: true });
  } catch (err: any) {
    if (!err.message?.includes('BUSYGROUP')) throw err;
  }

  console.log(`[ws-fanout] Consumer started on ${config.stream}/${config.group}`);

  const loop = async () => {
    while (running) {
      try {
        const entries = await redis.xReadGroup(config.group, consumer, [
          { key: config.stream, id: '>' },
        ], { COUNT: 10, BLOCK: BLOCK_MS });

        if (!entries || entries.length === 0) continue;

        for (const s of entries) {
          for (const entry of s.messages) {
            const eventId = entry.message.eventId;
            const dedupeKey = `${DEDUPE_PREFIX}.${config.stream}:${eventId}`;

            // Dedupe
            const seen = await redis.get(dedupeKey);
            if (seen) {
              await redis.xAck(config.stream, config.group, entry.id);
              continue;
            }

            const type = entry.message.type;
            const handler = config.handlers[type];
            if (handler) {
              handler(entry.message);
              metrics.deliveries.inc(config.stream, type);
            }

            await redis.set(dedupeKey, '1', { EX: DEDUPE_TTL });
            await redis.xAck(config.stream, config.group, entry.id);
          }
        }
      } catch (err) {
        if (!running) break;
        console.error(`[ws-fanout] Error on ${config.stream}:`, err);
        await new Promise((r) => setTimeout(r, 2000));
      }
    }
  };

  loop();
  return () => { running = false; };
}

// ── Event handlers ───────────────────────────────────────────────────

export function createUserEventsHandlers(): Record<string, (msg: Record<string, string>) => void> {
  return {
    'journey.unlocked': (msg) => {
      const payload = JSON.parse(msg.payload || '{}');
      registry.sendToUser(payload.userId, JSON.stringify({ type: 'journey.unlocked', payload }));
    },
    'weakness-model.build.failed': (msg) => {
      const payload = JSON.parse(msg.payload || '{}');
      registry.sendToUser(payload.userId, JSON.stringify({ type: 'weakness-model.build.failed', payload }));
    },
    'user.exam.activated': (msg) => {
      const payload = JSON.parse(msg.payload || '{}');
      registry.sendToUser(payload.userId, JSON.stringify({ type: 'user.exam.activated', payload }));
    },
  };
}

export function createAssessmentEventsHandlers(): Record<string, (msg: Record<string, string>) => void> {
  return {
    'diagnostic.progress.updated': (msg) => {
      const payload = JSON.parse(msg.payload || '{}');
      registry.sendToChannel(`user.${payload.userId}.diagnostic`, JSON.stringify({
        type: 'diagnostic.progress.updated',
        payload,
      }));
    },
  };
}

export function createContentEventsHandlers(): Record<string, (msg: Record<string, string>) => void> {
  return {
    'content.exam.status_changed': (msg) => {
      const payload = JSON.parse(msg.payload || '{}');
      // Only broadcast on waitlist channels if previous status was WAITLIST
      if (payload.previousStatus === 'WAITLIST') {
        registry.sendToChannel(`waitlist.count.${payload.examId}`, JSON.stringify({
          type: 'content.exam.status_changed',
          payload,
        }));
      }
    },
  };
}
