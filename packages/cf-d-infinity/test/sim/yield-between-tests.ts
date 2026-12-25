// 試験の間で、本物のイベントループを 1 度回す。
//
// シミュレータと SQL の試験はマイクロタスクだけで進むので、同じファイルの試験が続くと、vitest の親プロセスからの返事
// (onTaskUpdate) を読む番が来ない。それが 60 秒続くと、全ての試験が通っていても、vitest は時間切れの誤りで失敗する。混んだ
// 機械では、普段 30 秒で終わるファイルでも起こる。1 つの試験の中で長く回る分は、SimCluster.run が手放す。
import { afterEach } from "vitest";

afterEach(() => new Promise<void>((resolve) => setImmediate(resolve)));
