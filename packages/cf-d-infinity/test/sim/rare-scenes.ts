/**
 * 1 つの seed に数回しか起きない場面 (TOAST の行の書換え、項目と行が別の Region に離れた行、など) が、起きたことを確かめる。
 * 起きない seed もあるので、試験に書いてある決まった seed で動かすときだけ確かめる。seed を環境変数で差し替える掃引
 * (scripts/sweep.mjs、scripts/nightly.sh) では飛ばす: そこで落とすと、欠陥のない seed を欠陥と数える。
 * 掃引は違反がないことと、どの seed でも何度も起きること (確定や分割の数) を確かめる。
 */
export const expectRareScenes = (seedsVariable: string, check: () => void) => {
  if (process.env[seedsVariable] === undefined) check();
};
