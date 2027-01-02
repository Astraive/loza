import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { Logger } from "../src/core/logger.ts";
import { EventClosedError } from "../src/core/errors.ts";
import { MemorySink } from "../src/sinks/standard-sinks.ts";
import { Event, String, Int, setClock } from "../src/core/event.ts";
import {
  ProcessHandle,
  TimerHandle,
  GroupHandle,
  withProcess,
  withGroup,
  withTimer,
  measure,
  phase,
  span,
  step,
  stopwatch,
} from "../src/core/timing.ts";

function withClock(run: (setNow: (value: number) => void) => void): void {
  const originalNow = Date.now;
  let now = 1000;
  const previousClock = setClock(() => now);
  Date.now = () => now;
  try {
    run((value) => {
      now = value;
    });
  } finally {
    Date.now = originalNow;
    setClock(previousClock);
  }
}

describe("Timing boundaries", () => {
  it("rejects timing-handle completion after event emission", async () => {
    const uncoercibleError = {
      [Symbol.toPrimitive]() {
        throw new Error("error coercion should not run");
      },
    };
    const completions: { name: string; start: (event: Event) => () => void }[] =
      [
        {
          name: "process.finish",
          start: (event) => {
            const handle = event.startProcess("late");
            return () => handle.finish();
          },
        },
        {
          name: "process.finishError",
          start: (event) => {
            const handle = event.startProcess("late");
            return () => handle.finishError(new Error("late"));
          },
        },
        {
          name: "timer.stop",
          start: (event) => {
            const handle = event.startTimer("late");
            return () => handle.stop();
          },
        },
        {
          name: "timer.stopError",
          start: (event) => {
            const handle = event.startTimer("late");
            return () => handle.stopError(new Error("late"));
          },
        },
        {
          name: "group.finish",
          start: (event) => {
            const handle = event.startGroup("late");
            return () => handle.finish();
          },
        },
        {
          name: "group.finishError",
          start: (event) => {
            const handle = event.startGroup("late");
            return () => handle.finishError(new Error("late"));
          },
        },
        {
          name: "process.finishError coercion",
          start: (event) => {
            const handle = event.startProcess("late");
            return () => handle.finishError(uncoercibleError);
          },
        },
        {
          name: "timer.stopError coercion",
          start: (event) => {
            const handle = event.startTimer("late");
            return () => handle.stopError(uncoercibleError);
          },
        },
        {
          name: "group.finishError coercion",
          start: (event) => {
            const handle = event.startGroup("late");
            return () => handle.finishError(uncoercibleError);
          },
        },
      ];

    for (const completion of completions) {
      const sink = new MemorySink();
      const logger = new Logger({ service: "svc", sink });
      const event = logger.startEvent({ event: "timed" });
      const complete = completion.start(event);
      logger.finish(event, "success");
      await logger.emit(event);

      assert.throws(complete, EventClosedError, completion.name);
      assert.equal(
        event.processes.length,
        0,
        `${completion.name} changed processes`,
      );
      assert.equal(event.timers.length, 0, `${completion.name} changed timers`);
      assert.equal(event.groups.length, 0, `${completion.name} changed groups`);
      assert.equal(
        sink.getLength(),
        1,
        `${completion.name} emitted an unexpected event`,
      );
      await logger.shutdown();
    }
  });

  it("preserves callback errors when wrappers emit before throwing", async () => {
    const wrappers: {
      name: string;
      run: (event: Event, callback: () => void) => void;
    }[] = [
      {
        name: "process",
        run: (event, callback) => withProcess(event, "wrapped", callback),
      },
      {
        name: "group",
        run: (event, callback) => withGroup(event, "wrapped", callback),
      },
      {
        name: "timer",
        run: (event, callback) => withTimer(event, "wrapped", callback),
      },
    ];

    for (const wrapper of wrappers) {
      const sink = new MemorySink();
      const logger = new Logger({ service: "svc", sink });
      const event = logger.startEvent({ event: "timed" });
      const originalError = new Error(`${wrapper.name} callback failed`);
      let emission: Promise<string | null> | undefined;

      assert.throws(
        () =>
          wrapper.run(event, () => {
            emission = logger.emit(event);
            throw originalError;
          }),
        (error) => error === originalError,
        wrapper.name,
      );
      assert.ok(emission, `${wrapper.name} did not emit`);
      await emission;
      assert.equal(sink.getLength(), 1);
      await logger.shutdown();
    }
  });

  it("propagates non-closure timing cleanup errors", () => {
    const wrappers: {
      name: string;
      run: (event: Event, callback: () => void) => void;
    }[] = [
      {
        name: "process",
        run: (event, callback) => withProcess(event, "wrapped", callback),
      },
      {
        name: "group",
        run: (event, callback) => withGroup(event, "wrapped", callback),
      },
      {
        name: "timer",
        run: (event, callback) => withTimer(event, "wrapped", callback),
      },
    ];
    const cleanupError = new Error("cleanup coercion failed");

    for (const wrapper of wrappers) {
      const event = new Event(
        { event: "timed", service: "svc" },
        "svc",
        "test",
      );
      const callbackError = {
        [Symbol.toPrimitive]() {
          throw cleanupError;
        },
      };

      assert.throws(
        () =>
          wrapper.run(event, () => {
            throw callbackError;
          }),
        (error) => error === cleanupError,
        wrapper.name,
      );
    }
  });

  it("rechecks mutability when error coercion emits the event", async () => {
    const completions: {
      name: string;
      start: (event: Event) => (err: unknown) => void;
    }[] = [
      {
        name: "process.finishError",
        start: (event) => {
          const handle = event.startProcess("late");
          return (err) => handle.finishError(err);
        },
      },
      {
        name: "timer.stopError",
        start: (event) => {
          const handle = event.startTimer("late");
          return (err) => handle.stopError(err);
        },
      },
      {
        name: "group.finishError",
        start: (event) => {
          const handle = event.startGroup("late");
          return (err) => handle.finishError(err);
        },
      },
    ];

    for (const completion of completions) {
      const sink = new MemorySink();
      const logger = new Logger({ service: "svc", sink });
      const event = logger.startEvent({ event: "timed" });
      const complete = completion.start(event);

      let emission: Promise<string | null> | undefined;
      const reentrantError = {
        [Symbol.toPrimitive]() {
          emission = logger.emit(event);
          return "late";
        },
      };

      assert.throws(
        () => complete(reentrantError),
        EventClosedError,
        completion.name,
      );
      assert.ok(emission, `${completion.name} did not coerce its error`);
      await emission;
      assert.equal(
        event.processes.length,
        0,
        `${completion.name} changed processes`,
      );
      assert.equal(event.timers.length, 0, `${completion.name} changed timers`);
      assert.equal(event.groups.length, 0, `${completion.name} changed groups`);
      assert.equal(
        sink.getLength(),
        1,
        `${completion.name} emitted an unexpected event`,
      );
      await logger.shutdown();
    }
  });

  it("rechecks mutability when attribute getters emit the event", async () => {
    const completions: {
      name: string;
      start: (event: Event) => (attr: { key: string; value: string }) => void;
    }[] = [
      {
        name: "process.finish",
        start: (event) => {
          const handle = event.startProcess("late");
          return (attr) => handle.finish(attr);
        },
      },
      {
        name: "timer.stop",
        start: (event) => {
          const handle = event.startTimer("late");
          return (attr) => handle.stop(attr);
        },
      },
      {
        name: "group.finish",
        start: (event) => {
          const handle = event.startGroup("late");
          return (attr) => handle.finish(attr);
        },
      },
    ];

    for (const completion of completions) {
      const sink = new MemorySink();
      const logger = new Logger({ service: "svc", sink });
      const event = logger.startEvent({ event: "timed" });
      const complete = completion.start(event);
      let emission: Promise<string | null> | undefined;
      const attr = {
        get key() {
          emission = logger.emit(event);
          return "late";
        },
        value: "value",
      };

      assert.throws(() => complete(attr), EventClosedError, completion.name);
      assert.ok(emission, `${completion.name} did not emit the event`);
      await emission;
      assert.equal(
        event.processes.length,
        0,
        `${completion.name} changed processes`,
      );
      assert.equal(event.timers.length, 0, `${completion.name} changed timers`);
      assert.equal(event.groups.length, 0, `${completion.name} changed groups`);
      assert.equal(
        sink.getLength(),
        1,
        `${completion.name} emitted an unexpected event`,
      );
      await logger.shutdown();
    }
  });

  it("rechecks mutability when timing collection getters emit the event", async () => {
    const completions: {
      name: string;
      collection: "processes" | "timers" | "groups";
      start: (event: Event) => () => void;
    }[] = [
      {
        name: "process.finish",
        collection: "processes",
        start: (event) => {
          const handle = event.startProcess("late");
          return () => handle.finish();
        },
      },
      {
        name: "timer.stop",
        collection: "timers",
        start: (event) => {
          const handle = event.startTimer("late");
          return () => handle.stop();
        },
      },
      {
        name: "group.finish",
        collection: "groups",
        start: (event) => {
          const handle = event.startGroup("late");
          return () => handle.finish();
        },
      },
    ];

    for (const completion of completions) {
      const sink = new MemorySink();
      const logger = new Logger({ service: "svc", sink });
      const event = logger.startEvent({ event: "timed" });
      const complete = completion.start(event);
      let collection = event[completion.collection];
      let emission: Promise<string | null> | undefined;
      Object.defineProperty(event, completion.collection, {
        configurable: true,
        get() {
          emission ??= logger.emit(event);
          return collection;
        },
        set(value) {
          collection = value;
        },
      });

      assert.throws(complete, EventClosedError, completion.name);
      assert.ok(emission, `${completion.name} did not emit the event`);
      await emission;
      assert.equal(
        collection.length,
        0,
        `${completion.name} mutated the captured collection`,
      );
      assert.equal(
        sink.getLength(),
        1,
        `${completion.name} emitted an unexpected event`,
      );
      await logger.shutdown();
    }
  });

  it("records process, group, and timer entries with attrs and status codes", () => {
    withClock((setNow) => {
      const event = new Event(
        { event: "timed", service: "svc" },
        "svc",
        "test",
      );
      setNow(1010);
      const process = event.startProcess("step");
      assert.equal(process instanceof ProcessHandle, true);
      setNow(1030);
      process.finish(String("detail", "value"), Int("status_code", 201));
      const group = event.startGroup("phase");
      assert.equal(group instanceof GroupHandle, true);
      setNow(1050);
      group.finish(String("detail", "group"), Int("status_code", 202));
      const timer = event.startTimer("span");
      assert.equal(timer instanceof TimerHandle, true);
      setNow(1080);
      timer.stop(String("detail", "timer"), Int("status_code", 203));
      assert.equal(process.duration(), 70);
      assert.equal(group.duration(), 50);
      assert.equal(timer.duration(), 30);
      assert.equal(event.processes[0].status_code, 201);
      assert.equal(event.processes[0].attrs?.detail, "value");
      assert.equal("detail" in event.processes[0], false);
      assert.equal(event.groups[0].status_code, 202);
      assert.equal(event.groups[0].detail, "group");
      assert.equal(event.timers[0].status_code, 203);
      assert.equal(event.timers[0].detail, "timer");
      timer.stopTimer();
      assert.equal(event.timers.length, 2);
    });
  });

  it("records attrs passed to withProcess/withGroup/withTimer and phase/span/step", () => {
    withClock(() => {
      const event = new Event(
        { event: "timed", service: "svc" },
        "svc",
        "test",
      );
      withProcess(event, "p", () => {}, String("key", "a"), Int("value", 1));
      withGroup(event, "g", () => {}, String("key", "a"));
      withTimer(event, "t", () => {}, String("key", "a"));
      phase(event, "ph", String("key", "a")).finish();
      span(event, "sp", String("key", "a")).stop();
      step(event, "st", String("key", "a")).finish();
      assert.equal(event.processes[0].attrs?.key, "a");
      assert.equal(event.processes[0].attrs?.value, 1);
      assert.equal(event.groups[0].key, "a");
      assert.equal(event.timers[0].key, "a");
      assert.equal(event.groups[1].key, "a");
      assert.equal(event.timers[1].key, "a");
      assert.equal(event.processes[1].attrs?.key, "a");
      assert.equal("attrs" in event.processes[0], true);
      assert.equal("attrs" in event.groups[0], false);
      assert.equal("attrs" in event.timers[0], false);
    });
  });

  it("applies creation-time status codes and merges with finish-time attrs", () => {
    withClock(() => {
      const event = new Event(
        { event: "timed", service: "svc" },
        "svc",
        "test",
      );
      event
        .startProcess("p", String("created", "yes"), Int("status_code", 201))
        .finish(String("finished", "yes"));
      assert.equal(event.processes[0].status_code, 201);
      assert.equal(event.processes[0].attrs?.created, "yes");
      assert.equal(event.processes[0].attrs?.finished, "yes");
      assert.equal("created" in event.processes[0], false);
      assert.equal("finished" in event.processes[0], false);
    });
  });

  it("records errors and supports timing aliases and standalone stopwatches", () => {
    withClock((setNow) => {
      const event = new Event(
        { event: "timed", service: "svc" },
        "svc",
        "test",
      );
      setNow(1010);
      step(event, "step").finishError("failed");
      phase(event, "phase").finishGroupError(new Error("group failed"));
      span(event, "span").stop();
      withProcess(event, "wrapped", () => {}, String("k", "v"));
      withGroup(event, "wrapped-group", () => {});
      withTimer(event, "wrapped-timer", () => {});
      assert.equal(event.processes.length, 2);
      assert.equal(event.groups.length, 2);
      assert.equal(event.timers.length, 2);
      assert.throws(
        () =>
          withProcess(event, "bad", () => {
            throw new Error("process");
          }),
        /process/,
      );
      assert.throws(
        () =>
          withGroup(event, "bad-group", () => {
            throw new Error("group");
          }),
        /group/,
      );
      assert.throws(
        () =>
          withTimer(event, "bad-timer", () => {
            throw new Error("timer");
          }),
        /timer/,
      );

      setNow(1050);
      const measured = measure();
      const stopped = stopwatch();
      setNow(1060);
      assert.equal(measured.elapsed(), 10);
      assert.equal(stopped.elapsed(), 10);
    });
  });
  it("records a timer entry when the withTimer wrapped function throws", () => {
    withClock((setNow) => {
      const event = new Event(
        { event: "timed", service: "svc" },
        "svc",
        "test",
      );
      setNow(1010);
      assert.throws(
        () =>
          withTimer(event, "failing", () => {
            setNow(1025);
            throw new Error("timer exploded");
          }),
        /timer exploded/,
      );
      assert.equal(event.timers.length, 1);
      assert.equal(event.timers[0].name, "failing");
      assert.equal(event.timers[0].duration_ms, 15);
      assert.equal(
        event.timers[0].error_message,
        "Error: timer exploded",
      );
    });
  });

  it("handles timing adapters with empty event state and omitted attrs", () => {
    withClock((setNow) => {
      const processEvent: Record<string, any> = {};
      const process = new ProcessHandle(processEvent, "empty-process", 1, 1000);
      setNow(1010);
      process.finish(null, { key: "status_code", value: 0 });
      assert.equal(processEvent.processes.length, 1);

      const groupEvent: Record<string, any> = {};
      const group = new GroupHandle(groupEvent, "empty-group", 1000);
      setNow(1020);
      group.finish(null, { key: "status_code", value: 0 });
      assert.equal(groupEvent.groups.length, 1);

      const timerEvent: Record<string, any> = {};
      const timer = new TimerHandle(timerEvent, "empty-timer", 1000);
      setNow(1030);
      timer.stop(null, { key: "status_code", value: 0 });
      assert.equal(timerEvent.timers.length, 1);
    });
  });

  // The shared extractStatusCode helper is the single source of truth for
  // status-code parsing; all three handles must observe identical behaviour.
  it("extracts numeric status codes and keeps other attrs consistent across handles", () => {
    withClock((setNow) => {
      const event = new Event(
        { event: "timed", service: "svc" },
        "svc",
        "test",
      );
      setNow(1010);
      const process = event.startProcess("step");
      const group = event.startGroup("phase");
      const timer = event.startTimer("span");
      setNow(1020);

      // A numeric status code is lifted out of attrs; a non-numeric one stays an attr.
      process.finish(
        Int("status_code", 201),
        String("detail", "value"),
        String("status_code", "oops"),
      );
      group.finish(
        Int("status_code", 202),
        String("detail", "value"),
        String("status_code", "oops"),
      );
      timer.stop(
        Int("status_code", 203),
        String("detail", "value"),
        String("status_code", "oops"),
      );

      assert.equal(event.processes[0].status_code, 201);
      assert.equal(event.processes[0].attrs?.detail, "value");
      assert.equal("detail" in event.processes[0], false);

      for (const [entry, code] of [
        [event.groups[0], 202],
        [event.timers[0], 203],
      ] as const) {
        assert.equal(entry.status_code, code);
        assert.equal(entry.detail, "value");
        assert.equal("attrs" in entry, false);
      }
    });
  });

  it("omits status_code consistently when it is absent, zero, or non-numeric", () => {
    withClock((setNow) => {
      const event = new Event(
        { event: "timed", service: "svc" },
        "svc",
        "test",
      );
      setNow(1010);
      const process = event.startProcess("step");
      const group = event.startGroup("phase");
      const timer = event.startTimer("span");
      setNow(1020);

      // Zero is treated as "no status code"; a string status_code is kept as an attr.
      process.finish(Int("status_code", 0));
      group.finish(String("status_code", "500"));
      timer.stop();

      assert.equal("status_code" in event.processes[0], false);
      assert.equal("status_code" in event.groups[0], false);
      assert.equal("status_code" in event.timers[0], false);
    });
  });
});
