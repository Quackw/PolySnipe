export const MAX_REPLAY_TTL_MS = 300_000;

export function readReplayTtl(env = process.env) {
  if (env.POLYSNIPE_B_REPLAY_ENABLE !== '1') return 0;
  const value = Number(env.POLYSNIPE_B_REPLAY_TTL_MS ?? '180000');
  if (!validReplayTtl(value) || value === 0) throw Error('B_REPLAY_TTL_INVALID');
  return value;
}

export function validReplayTtl(value) {
  return Number.isSafeInteger(value) && value >= 0 && value <= MAX_REPLAY_TTL_MS;
}

export function readReplayFrame(value) {
  if (!value || !Object.hasOwn(value, 'replay_v1')) return null;
  const receivedAt = value.replay_v1?.received_at_ms;
  const envelope = value.envelope;
  if (
    !Number.isSafeInteger(receivedAt) ||
    receivedAt <= 0 ||
    !envelope ||
    typeof envelope !== 'object' ||
    Array.isArray(envelope) ||
    Object.hasOwn(envelope, 'replay_v1')
  )
    throw Error('B_REPLAY_FRAME_INVALID');
  return { envelope, receivedAt };
}

export function replayIsFresh(envelope, receivedAt, ttlMs, now) {
  const timestamp = Number(envelope?.payload?.timestamp);
  return (
    validReplayTtl(ttlMs) &&
    ttlMs > 0 &&
    Number.isSafeInteger(now) &&
    Number.isSafeInteger(receivedAt) &&
    now - receivedAt >= 0 &&
    now - receivedAt <= ttlMs &&
    Number.isSafeInteger(timestamp) &&
    timestamp > 0 &&
    now - timestamp * 1000 <= ttlMs &&
    timestamp * 1000 <= receivedAt + 5000
  );
}
