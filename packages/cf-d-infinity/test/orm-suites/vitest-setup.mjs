// 今動いているテストの名前を、文を記録する側 (shim/host.ts) へ渡す。
import { afterEach, beforeEach } from "vitest";

const nameOf = (task) => (task.suite && task.suite.name ? `${nameOf(task.suite)} > ${task.name}` : task.name);
beforeEach((ctx) => {
  globalThis.__ormSuiteTest = `${ctx.task.file.name.replace(/^tests\//, "")} > ${nameOf(ctx.task)}`;
});
afterEach(() => {
  globalThis.__ormSuiteTest = "";
});
