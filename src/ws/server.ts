/**
 * WebSocket server — authenticated connections with channel subscriptions.
 */
import { Server as HttpServer } from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import jwt from 'jsonwebtoken';
import { registry } from './connection-registry';

let publicKey: string | null = null;

function getPublicKey(): string {
  if (publicKey) return publicKey;
  const key = process.env.JWT_PUBLIC_KEY;
  if (key) {
    publicKey = key.replace(/\\n/g, '\n');
    return publicKey;
  }
  throw new Error('JWT_PUBLIC_KEY not configured');
}

export function createWebSocketServer(server: HttpServer): WebSocketServer {
  const wss = new WebSocketServer({ server, path: '/ws' });

  wss.on('connection', (ws: WebSocket, req) => {
    // Extract token from query string
    const url = new URL(req.url || '', `http://${req.headers.host}`);
    const token = url.searchParams.get('token');

    if (!token) {
      ws.close(4001, 'Missing token');
      return;
    }

    try {
      const decoded = jwt.verify(token, getPublicKey(), { algorithms: ['RS256'] }) as jwt.JwtPayload;
      const userId = decoded.sub;
      if (!userId) {
        ws.close(4001, 'Invalid token: missing subject');
        return;
      }

      const conn = registry.register(ws, userId);

      // Handle subscribe messages from client
      ws.on('message', (raw: Buffer) => {
        try {
          const msg = JSON.parse(raw.toString());
          if (msg.action === 'subscribe' && typeof msg.channel === 'string') {
            registry.subscribe(conn, msg.channel);
          }
        } catch {
          // Ignore malformed messages
        }
      });

      ws.on('close', () => {
        registry.unregister(conn);
      });

      ws.on('error', () => {
        registry.unregister(conn);
      });

      // Send welcome
      ws.send(JSON.stringify({ type: 'connected', userId }));
    } catch (err) {
      ws.close(4001, 'Invalid token');
    }
  });

  console.log('[ws] WebSocket server ready at /ws');
  return wss;
}
