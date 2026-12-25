// @miniflare/d1 と @miniflare/shared の差し替え。D∞ の D1 互換 API を返す。
import { D1Database as DinfD1 } from "../../../src/api/d1-api";
import { openDatabase, type HostDatabase } from "./host";

export const createSQLiteDB = async (path: string): Promise<HostDatabase> => openDatabase(path);

export class D1DatabaseAPI {
  constructor(readonly db: HostDatabase) {}
}

export class D1Database extends DinfD1 {
  constructor(api: D1DatabaseAPI) {
    super(api.db as unknown as ConstructorParameters<typeof DinfD1>[0]);
  }
}

/** 名前から D1 互換の束縛を作る (Miniflare の getD1Database の代わり)。 */
export const openD1 = (name: string) => new D1Database(new D1DatabaseAPI(openDatabase(name)));
