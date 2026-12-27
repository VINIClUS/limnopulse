import fc from "fast-check";
import { expect, it } from "vitest";
import { createLimiter } from "./limit";

type Task = { fails: boolean; aborted: "before" | "waiting" | "never" };
const tasks = fc.array(
  fc.record<Task>({
    fails: fc.boolean(),
    aborted: fc.constantFrom("before", "waiting", "never"),
  }),
  { maxLength: 30 },
);

it("never runs more tasks than slots and settles every one", async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.integer({ min: 1, max: 5 }),
      tasks,
      async (slots, plan) => {
        const limit = createLimiter(slots);
        let running = 0;
        let most = 0;
        const started = new Set<number>();
        const results = plan.map((task, index) => {
          const controller = new AbortController();
          if (task.aborted === "before") controller.abort();
          const result = limit(controller.signal, async () => {
            started.add(index);
            running += 1;
            most = Math.max(most, running);
            await Promise.resolve();
            running -= 1;
            if (task.fails) throw new Error("failed");
            return index;
          });
          if (task.aborted === "waiting") controller.abort();
          return result;
        });
        const settled = await Promise.allSettled(results);

        expect(most).toBeLessThanOrEqual(slots);
        expect(running).toBe(0);
        settled.forEach((result, index) => {
          if (plan[index].aborted === "before")
            expect(started.has(index)).toBe(false);
          if (!started.has(index)) expect(result.status).toBe("rejected");
          if (plan[index].aborted === "never") {
            expect(started.has(index)).toBe(true);
            expect(result.status).toBe(
              plan[index].fails ? "rejected" : "fulfilled",
            );
          }
        });
        let refilled = 0;
        const block = new Promise<void>(() => {});
        for (let index = 0; index < slots + 1; index += 1)
          void limit(new AbortController().signal, () => {
            refilled += 1;
            return block;
          });
        await new Promise((resolve) => setTimeout(resolve));
        expect(refilled).toBe(slots);
      },
    ),
  );
});

it("drops a waiting task that is aborted without running it", async () => {
  const limit = createLimiter(1);
  let finish = () => {};
  const first = limit(
    new AbortController().signal,
    () => new Promise<void>((resolve) => (finish = resolve)),
  );
  const controller = new AbortController();
  let ran = false;
  const second = limit(controller.signal, async () => {
    ran = true;
  });
  controller.abort();

  await expect(second).rejects.toMatchObject({ name: "AbortError" });
  finish();
  await first;
  expect(ran).toBe(false);
});
