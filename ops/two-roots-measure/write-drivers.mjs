// two-roots-measure / write-drivers.mjs
// =====================================================================
// The controller's two drivers that WRITE to the topic: writeEachSide and
// seatEachSide. Both are built on functions handed in, one set per side,
// each LOCAL to its group, so they are tested on fakes:
//   sides: { A: { publish(body) -> { msgId, confirmed }, seat() -> true }, B: { ... } }
//
// THE TOKEN. `tok.live()` is asked immediately before EVERY write and every
// seat. Once it says no, nothing more is sent. One write is in flight at a
// time, and the driver's promise stays open until the last write it sent has
// settled: the controller never sees this driver as finished while a write
// of its is still on its way.
//
// A KEY IS A WRITE THAT WAS CONFIRMED. A write that is not confirmed, gives
// no full message id, or repeats an id, is THROWN with its side and number.
// It is not left out of the list: it may have landed, and a list missing an
// id that exists would make a true union read as a wrong one.
//
// A body carries the run id, the side and the write's number. It never
// carries a node id.
// =====================================================================
const MSG = /^[0-9a-f]{64}$/;
const SIDES = ['A', 'B'];

export function makeWriters({ sides }) {
  for (const s of SIDES) if (typeof sides?.[s]?.publish !== 'function' || typeof sides?.[s]?.seat !== 'function') throw new Error(`makeWriters: side ${s} needs publish and seat`);
  // Before EACH operation: the token is live, and, where the token can ask it, the release latch reads "not released"
  // (revision 24). `began()` tells the controller that one more operation was started.
  const clear = async (tok) => { if (typeof tok?.live !== 'function' || tok.live() !== true) return false; if (typeof tok.check === 'function') { if ((await tok.check()) !== true) return false; if (tok.live() !== true) return false; } if (typeof tok.began === 'function' && tok.began() === false) return false; return true; };   // live is read again after the await, and `began` may still refuse

  /** run.writesPerSide writes on each side, A1 B1 A2 B2 ... Returns { keys, bySide: { A, B }, stoppedEarly }. */
  async function writeEachSide(run, tok) {
    const n = run?.writesPerSide;
    if (!Number.isInteger(n) || n < 1) throw new Error('writeEachSide: the run does not say how many writes per side');
    if (typeof run?.runId !== 'string' || !run.runId) throw new Error('writeEachSide: the run has no id');
    const bySide = { A: [], B: [] }, seen = new Set(); let stoppedEarly = false;
    outer: for (let i = 1; i <= n; i++) for (const s of SIDES) {
      if (!(await clear(tok))) { stoppedEarly = true; break outer; }
      let r; try { r = await sides[s].publish({ kind: 'two-roots-write', runId: run.runId, side: s, n: i }); } catch (e) { throw new Error(`write ${i} on side ${s} threw (${String(e?.message || e).slice(0, 80)})`); }
      if (typeof r?.msgId !== 'string' || !MSG.test(r.msgId)) throw new Error(`write ${i} on side ${s} returned no full message id`);
      if (r.confirmed !== true) throw new Error(`write ${i} on side ${s} was not confirmed: it may or may not have landed`);
      if (seen.has(r.msgId)) throw new Error(`write ${i} on side ${s} returned an id an earlier write returned`);
      seen.add(r.msgId); bySide[s].push(r.msgId);
    }
    return { keys: [...bySide.A, ...bySide.B], bySide, stoppedEarly };
  }

  /** The empty run: one subscriber seated on each side, nothing written. Returns { seated: { A, B }, stoppedEarly }. */
  async function seatEachSide(run, tok) {
    const seated = { A: false, B: false }; let stoppedEarly = false;
    for (const s of SIDES) {
      if (!(await clear(tok))) { stoppedEarly = true; break; }
      let ok; try { ok = await sides[s].seat(); } catch (e) { throw new Error(`the seat on side ${s} threw (${String(e?.message || e).slice(0, 80)})`); }
      if (ok !== true) throw new Error(`the seat on side ${s} was not taken`);
      seated[s] = true;
    }
    return { seated, stoppedEarly };
  }
  return { writeEachSide, seatEachSide };
}
