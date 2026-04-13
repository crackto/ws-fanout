/**
 * Connection registry — maps userId to active WebSocket connections
 * and manages channel subscriptions.
 *
 * Per-connection send buffer capped at 64 messages; over that, drop oldest.
 */
import { WebSocket } from 'ws';

const MAX_BUFFER = 64;

interface Connection {
  ws: WebSocket;
  userId: string;
  channels: Set<string>;
  buffer: string[];
}

class ConnectionRegistry {
  private byUserId = new Map<string, Set<Connection>>();
  private byChannel = new Map<string, Set<Connection>>();
  private allConnections = new Set<Connection>();

  register(ws: WebSocket, userId: string): Connection {
    const conn: Connection = { ws, userId, channels: new Set(), buffer: [] };
    this.allConnections.add(conn);

    if (!this.byUserId.has(userId)) {
      this.byUserId.set(userId, new Set());
    }
    this.byUserId.get(userId)!.add(conn);

    // Auto-subscribe to user-specific channel
    this.subscribe(conn, `user.${userId}`);

    return conn;
  }

  unregister(conn: Connection): void {
    this.allConnections.delete(conn);
    this.byUserId.get(conn.userId)?.delete(conn);
    for (const ch of conn.channels) {
      this.byChannel.get(ch)?.delete(conn);
    }
  }

  subscribe(conn: Connection, channel: string): void {
    conn.channels.add(channel);
    if (!this.byChannel.has(channel)) {
      this.byChannel.set(channel, new Set());
    }
    this.byChannel.get(channel)!.add(conn);
  }

  /** Send a message to all connections subscribed to a channel. */
  sendToChannel(channel: string, data: string): number {
    const conns = this.byChannel.get(channel);
    if (!conns) return 0;

    let delivered = 0;
    for (const conn of conns) {
      if (conn.ws.readyState === WebSocket.OPEN) {
        if (conn.buffer.length >= MAX_BUFFER) {
          conn.buffer.shift(); // drop oldest
          console.warn(`[ws] Buffer overflow for user=${conn.userId} channel=${channel}, dropping oldest`);
        }
        conn.ws.send(data);
        delivered++;
      }
    }
    return delivered;
  }

  /** Send to all connections for a specific user. */
  sendToUser(userId: string, data: string): number {
    return this.sendToChannel(`user.${userId}`, data);
  }

  getConnectionCount(): number {
    return this.allConnections.size;
  }

  getUserCount(): number {
    return this.byUserId.size;
  }
}

export const registry = new ConnectionRegistry();
