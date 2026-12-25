// run.mjs が esbuild で束ねて起動する子プロセス。1 プロセスがファイルを次々に処理する。
import { compareFile } from "./compare";
import { extract } from "./extract";

type Job =
  | { kind: "extract"; file: string; tclDir: string; out: string }
  | { kind: "compare"; script: string; out: string; regions?: 1 | 4; skip?: number[] };

process.on("message", (job: Job) => {
  const work =
    job.kind === "extract"
      ? extract(job.file, job.tclDir, job.out)
      : compareFile(job.script, job.out, { ...(job.regions ? { regions: job.regions } : {}), skip: new Set(job.skip), budgetMs: 45_000 });
  work.then(
    () => process.send!({ done: true }),
    (e: unknown) => process.send!({ done: true, error: e instanceof Error ? (e.stack ?? e.message) : String(e) }),
  );
});
