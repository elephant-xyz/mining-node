import assert from "node:assert/strict";
import { test } from "node:test";

test("a page reloads for another release before it takes its data", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  let source!: { onmessage(e: object): void };
  let closed = 0;
  const reload = t.mock.fn();
  Object.assign(globalThis, {
    document: {
      getElementById: () => null,
      addEventListener() {},
    },
    location: { reload },
    addEventListener() {},
    EventSource: class {
      constructor() {
        source = this as never;
      }
      close() {
        closed++;
      }
    },
  });
  // Not a literal: these types come without a browser's.
  const file: string = "../src/lib/live.ts";
  const { connect, holdReload, subscriptions } = await import(file);
  connect();
  const hear = (change: unknown) =>
    source.onmessage({ lastEventId: "1", data: JSON.stringify(change) });
  const drawn = t.mock.fn();
  subscriptions.problems(drawn);

  hear([{ node: { dashboard: "1" }, problems: { items: [] } }]);
  assert.equal(drawn.mock.callCount(), 1);
  hear({ node: { dashboard: "2" }, problems: [{ other: 1 }] });
  assert.equal(reload.mock.callCount(), 1);
  assert.equal(drawn.mock.callCount(), 1);
  assert.equal(closed, 1);

  // Unsaved text is worth more than a new page.
  holdReload(true);
  hear({ node: { dashboard: "2" }, problems: [{ other: 1 }] });
  assert.equal(reload.mock.callCount(), 1);
  assert.equal(drawn.mock.callCount(), 2);
});
