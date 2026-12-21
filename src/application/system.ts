type Counts = { jobs: Record<string, number>; releases: Record<string, number>; queueSize: number };

export function health({ readCounts }: { readCounts?: () => Counts }) {
  return { ok: true as const, ...readCounts?.() };
}

export function server({ startTime }: { startTime: number }) {
  const now = Date.now();
  return {
    name: "podible-backend" as const,
    runtime: "bun" as const,
    uptimeMs: now - startTime,
    now: new Date(now).toISOString(),
  };
}
