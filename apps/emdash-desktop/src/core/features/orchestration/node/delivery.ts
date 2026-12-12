import type { orchestrationWatches } from '@core/services/app-db/node/schema';

const byteLimit = 16 * 1024;
type Member = Pick<typeof orchestrationWatches.$inferSelect, 'promptId' | 'status' | 'result'>;

// Budget the encoded envelope (including escaping), keeping the reference even
// when a single result is much larger than the entire wake.
export function completionBatch(members: Member[]) {
  const results = members.map(({ promptId, status }) => ({
    promptId,
    status,
    text: '',
    truncated: true,
  }));
  const encode = () => JSON.stringify({ kind: 'untrusted_conversation_results', results });
  if (Buffer.byteLength(encode()) > byteLimit)
    throw new Error('Completion metadata exceeds delivery limit');
  for (const [index, member] of members.entries()) {
    const entry = results[index];
    const text = member.result ?? '';
    const chars = Array.from(text.slice(0, byteLimit + 2));
    let lo = 0;
    let hi = Math.min(byteLimit, chars.length);
    while (lo < hi) {
      const size = Math.ceil((lo + hi) / 2);
      entry.text = chars.slice(0, size).join('');
      if (Buffer.byteLength(encode()) <= byteLimit) lo = size;
      else hi = size - 1;
    }
    entry.text = chars.slice(0, lo).join('');
    if (entry.text === text) {
      entry.truncated = false;
      if (Buffer.byteLength(encode()) > byteLimit) entry.truncated = true;
    }
  }
  return encode();
}
