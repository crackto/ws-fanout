import express from 'express';
import cors from 'cors';
import http from 'http';
import { createClient, RedisClientType } from 'redis';
import { createWebSocketServer } from './ws/server';
import { registry } from './ws/connection-registry';
import { renderMetrics } from './metrics/prometheus';
import {
  startStreamConsumer,
  createUserEventsHandlers,
  createAssessmentEventsHandlers,
  createContentEventsHandlers,
} from './consumers/stream-consumer';
import { startWaitlistPubSubListener } from './consumers/waitlist-pubsub.listener';

const PORT = parseInt(process.env.PORT || '4008', 10);
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';

const app = express();
app.use(cors());

// Health check
app.get('/health', (_req, res) => {
  res.json({
    status: 'ok',
    service: 'ws-fanout',
    connections: registry.getConnectionCount(),
    users: registry.getUserCount(),
    uptime: Math.floor(process.uptime()),
    timestamp: new Date().toISOString(),
  });
});

// Prometheus metrics
app.get('/metrics', (_req, res) => {
  res.set('Content-Type', 'text/plain; charset=utf-8');
  res.send(renderMetrics());
});

const server = http.createServer(app);
createWebSocketServer(server);

async function start(): Promise<void> {
  // Connect to Redis
  const redis = createClient({ 
    url: REDIS_URL,
    socket: {
      reconnectStrategy: (retries: number) => {
        if (retries > 5) {
          console.error('[ws-fanout] Max reconnection attempts reached');
          return false;
        }
        const delay = Math.min(retries * 1000, 5000);
        console.log(`[ws-fanout] Reconnecting in ${delay}ms (attempt ${retries}/5)`);
        return delay;
      },
    },
  }) as RedisClientType;

  redis.on('error', (err) => {
    console.error('[ws-fanout] Redis error:', err.message);
    // Don't crash - just log the error
  });

  redis.on('reconnecting', () => {
    console.log('[ws-fanout] Attempting to reconnect to Redis');
  });

  redis.on('end', () => {
    console.log('[ws-fanout] Redis connection closed');
  });

  try {
    await redis.connect();
    console.log('[ws-fanout] Redis connected');
  } catch (err) {
    console.error('[ws-fanout] Redis connection failed:', err);
    console.error('[ws-fanout] Continuing without Redis - service will be degraded');
  }

  // Start stream consumers
  const stoppers: Array<() => void> = [];

  stoppers.push(await startStreamConsumer(redis, {
    stream: 'user-events',
    group: 'ws-fanout',
    handlers: createUserEventsHandlers(),
  }));

  stoppers.push(await startStreamConsumer(redis, {
    stream: 'assessment-events',
    group: 'ws-fanout',
    handlers: createAssessmentEventsHandlers(),
  }));

  stoppers.push(await startStreamConsumer(redis, {
    stream: 'content-events',
    group: 'ws-fanout',
    handlers: createContentEventsHandlers(),
  }));

  // Start waitlist pub/sub listener
  const stopPubSub = await startWaitlistPubSubListener(REDIS_URL);
  stoppers.push(stopPubSub as unknown as () => void);

  server.listen(PORT, () => {
    console.log(`[ws-fanout] Running on port ${PORT}`);
  });

  const shutdown = async () => {
    console.log('[ws-fanout] Shutting down...');
    for (const stop of stoppers) stop();
    await redis.quit();
    server.close();
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

start().catch((err) => {
  console.error('[ws-fanout] Failed to start:', err);
  process.exit(1);
});
