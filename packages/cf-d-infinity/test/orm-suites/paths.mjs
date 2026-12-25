import { tmpdir } from "node:os";
import { join } from "node:path";

/** 取ってきたテストと、組み立てた差し替えと、結果の置き場所。 */
export const suitesDir = process.env.ORM_SUITES_DIR ?? join(tmpdir(), "cf-d-infinity-orm-suites");
