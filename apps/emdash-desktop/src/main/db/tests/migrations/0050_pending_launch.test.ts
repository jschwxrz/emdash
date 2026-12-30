import { openFixture } from '@tooling/utils/db';
import { expect, it } from 'vitest';

it('leaves existing watches without an initial launch to dispatch', async () => {
  const fixture = await openFixture('pre-0050');
  try {
    expect(
      fixture.sqlite
        .prepare(
          "SELECT type, dflt_value FROM pragma_table_info('orchestration_watches') WHERE name = 'pending_launch'"
        )
        .get()
    ).toEqual({ type: 'TEXT', dflt_value: null });
  } finally {
    fixture.close();
  }
});
