import { openFixture } from '@tooling/utils/db';
import { expect, it } from 'vitest';

it('scopes durable MCP requests to their caller', async () => {
  const fixture = await openFixture('pre-0048');
  try {
    const insert = fixture.sqlite.prepare(
      "INSERT INTO orchestration_actions (caller_id, client_request_id, digest, task_id, state, created_at) VALUES (?, 'retry', 'digest', 'task', 'reserved', 0)"
    );
    insert.run('first');
    expect(() => insert.run('first')).toThrow(/unique/i);
    insert.run('second');
    expect(fixture.sqlite.prepare('SELECT * FROM orchestration_actions').all()).toHaveLength(2);
  } finally {
    fixture.close();
  }
});
