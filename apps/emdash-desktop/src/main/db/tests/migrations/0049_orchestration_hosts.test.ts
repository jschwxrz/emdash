import { openFixture } from '@tooling/utils/db';
import { expect, it } from 'vitest';

it('defaults legacy orchestration scopes to the local machine and root project', async () => {
  const fixture = await openFixture('pre-0049');
  try {
    const { sqlite } = fixture;
    expect(
      sqlite
        .prepare(
          "SELECT dflt_value FROM pragma_table_info('orchestration_roots') WHERE name='host_ref'"
        )
        .get()
    ).toEqual({ dflt_value: "'local:local'" });
    expect(
      sqlite
        .prepare(
          "SELECT name,dflt_value FROM pragma_table_info('orchestration_watches') WHERE name IN ('target_host_ref','target_project_id') ORDER BY name"
        )
        .all()
    ).toEqual([
      { name: 'target_host_ref', dflt_value: "'local:local'" },
      { name: 'target_project_id', dflt_value: null },
    ]);
  } finally {
    fixture.close();
  }
});
