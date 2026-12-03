import { vi } from 'vitest';

export {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  test,
} from 'vitest';

export { beforeAll as before } from 'vitest';

export const mock = {
  module: vi.doMock,
  restore: () => {
    vi.doUnmock('node:fs');
    vi.resetModules();
  },
};
