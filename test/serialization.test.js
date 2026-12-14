const assert = require("node:assert/strict");
const test = require("node:test");

const { serializeJob } = require("../lib/serialization");
const { serializeScheduler } = require("../lib/scheduler");

// K4: no live path supplies a `lockToken` property: BullMQ's Job carries `token`, which the live
// activation test shows is dropped, and this fixture covers the second name.
test("serialized jobs never carry a lock token property", () => {
  const serialized = serializeJob({
    id: "1",
    name: "email",
    token: "a-lock-token",
    lockToken: "a-lock-token",
  });
  assert.equal(Object.hasOwn(serialized, "token"), false);
  assert.equal(Object.hasOwn(serialized, "lockToken"), false);
  assert.doesNotMatch(JSON.stringify(serialized), /a-lock-token/);
});

// K4: a BullMQ v6 scheduler reply carries no `id`, so no live scheduler supplies the optional field.
test("a scheduler with an id keeps it and drops the template", () => {
  assert.deepEqual(
    serializeScheduler({
      id: "gateway",
      key: "repeat:gateway",
      name: "default",
      next: 1760000000000,
      pattern: "*/10 * * * * *",
      iterationCount: 42,
      template: { data: { should: "not appear" } },
    }),
    {
      id: "gateway",
      key: "repeat:gateway",
      name: "default",
      next: 1760000000000,
      pattern: "*/10 * * * * *",
      iterationCount: 42,
    },
  );
});
