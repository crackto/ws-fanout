/**
 * Simple Prometheus-compatible metrics for ws-fanout.
 */

class Counter {
  private counts = new Map<string, number>();

  inc(stream: string, type: string): void {
    const key = `${stream}:${type}`;
    this.counts.set(key, (this.counts.get(key) ?? 0) + 1);
  }

  toPrometheus(name: string): string {
    const lines: string[] = [];
    lines.push(`# HELP ${name} Total event deliveries`);
    lines.push(`# TYPE ${name} counter`);
    for (const [key, count] of this.counts) {
      const [stream, type] = key.split(':');
      lines.push(`${name}{stream="${stream}",type="${type}"} ${count}`);
    }
    return lines.join('\n');
  }
}

export const metrics = {
  deliveries: new Counter(),
};

export function renderMetrics(): string {
  const lines: string[] = [];
  lines.push(metrics.deliveries.toPrometheus('sb_ws_fanout_deliveries_total'));
  return lines.join('\n\n') + '\n';
}
