import { openFixture } from '@tooling/utils/db';
import { expect, it } from 'vitest';

it('keeps task lineage independent of workspace ancestry and starts without operations', async () => {
  const fixture = await openFixture('pre-0047');
  try {
    const { sqlite } = fixture;
    const parents = sqlite.prepare('SELECT parent_task_id FROM tasks').pluck().all();
    expect(parents).toEqual(Array(5).fill(null));
    const ancestry = sqlite.prepare('SELECT parent_id FROM workspaces WHERE parent_id IS NOT NULL');
    const before = ancestry.all();
    expect(before).toHaveLength(4);
    sqlite.exec(
      "UPDATE tasks SET parent_task_id = 'aaaa0001-0000-0000-0000-000000000000' WHERE id = 'aaaa0002-0000-0000-0000-000000000000'"
    );
    expect(ancestry.all()).toEqual(before);
    for (const table of ['roots', 'watches', 'inbox', 'deliveries']) {
      expect(sqlite.prepare(`SELECT * FROM orchestration_${table}`).all()).toEqual([]);
    }
  } finally {
    fixture.close();
  }
});
