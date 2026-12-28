// two-roots-measure / test-run-files-latch.mjs
// ONE reading of the release marker (Aster 05380195). Only a marker that is CONFIRMED ABSENT lets a driver write an enabled
// control. A marker that cannot be read, or does not parse, or parses to something that is not a release record, refuses the
// enable and reads as "closed" to the controller, while the two disables still write. In-memory files; no relay reads them,
// so every write here goes unacknowledged: what is checked is whether a file was written at all. RED against b00e4162.
import { layout, makeDrivers, releasedMarker, readLatch } from './run-files.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, SLOTS = ['b1-1', 'b1-2', 'b1-3', 'b2-1', 'b2-2', 'b2-3'], RID = 'r'.repeat(24);
const roster = SLOTS.map((name, i) => ({ name, id: (name.startsWith('b1') ? 'a' : 'b') + String(i + 1) + 'c'.repeat(64), side: name.startsWith('b1') ? 'A' : 'B' }));
const err = (code) => Object.assign(new Error(`${code}: simulated`), { code });
// `marker`: undefined = no such file; a string = its text; an Error = what reading it throws
function setup(marker) {
  const L = layout('/run', SLOTS), files = new Map(), writes = []; let clock = 1_800_000_000_000;
  const io = { read: (p) => { if (p === releasedMarker(L)) { if (marker === undefined) throw err('ENOENT'); if (marker instanceof Error) throw marker; return marker; } if (!files.has(p)) throw err('ENOENT'); return files.get(p); },
    write: (p, t) => { files.set(p, t); writes.push({ p, enabled: JSON.parse(t).enabled }); }, exists: (p) => files.has(p), now: () => clock, sleep: async (ms) => { clock += ms; } };
  return { L, io, writes, d: makeDrivers(L, io, { runId: RID, roster, ackMs: 50, pollMs: 10 }) };
}
const attempt = async (marker) => { const s = setup(marker); let cut = null, set = null, rel = null, relThrew = null;
  cut = await s.d.linkCut({}, { live: () => true }); try { await s.d.setControl({ dropPct: 0 }, { live: () => true }); set = 'wrote'; } catch (e) { set = String(e.message); }
  const enabledWrites = s.writes.filter((w) => w.enabled === true).length;
  try { rel = await s.d.released(); } catch (e) { relThrew = String(e.message); }
  await s.d.linkRelease(); try { await s.d.clearControl(); } catch { /* unacknowledged here: no relay reads it */ }
  return { cut, set, rel, relThrew, enabledWrites, disabledWrites: s.writes.filter((w) => w.enabled === false).length, latch: readLatch(s.L, s.io, RID) }; };
console.log('test-run-files-latch: only a marker confirmed absent lets an enabled control be written');

{
  const a = await attempt(undefined);
  check('1 NO MARKER (the read says no such file): the latch reads absent, the driver answers "not released", and both the cut (two files) and the frame control (one) are written enabled',
    a.latch.state === 'absent' && a.rel === false && a.relThrew === null && a.enabledWrites === 3, J([a.latch, a.rel, a.enabledWrites]));
}
{
  const eio = await attempt(err('EIO')), acces = await attempt(err('EACCES')), bare = await attempt(new Error('read failed'));
  const all = [eio, acces, bare];
  check('2 A MARKER THAT CANNOT BE READ IS NOT AN ABSENT MARKER: an i/o error, a permission error and an error with no code each refuse the cut ("could not be read") and the frame control, write NO enabled control, and make the latch driver answer closed (a reason, flagged unreadable) without throwing. The two disables are still written (three files)',
    all.every((x) => x.latch.state === 'unreadable' && x.enabledWrites === 0 && x.cut?.acknowledged === false && /could not be read/.test(String(x.cut?.problem)) && /could not be read/.test(x.set) && x.relThrew === null && x.rel && x.rel.unreadable === true && /could not be read/.test(String(x.rel.why)) && x.disabledWrites === 3),
    J(all.map((x) => [x.latch.state, x.enabledWrites, x.cut?.problem ?? null, x.set, x.rel, x.relThrew, x.disabledWrites])));
}
{
  const cut = await attempt('{"runId": "rrr'), empty = await attempt(''), notRecord = await attempt('{}'), list = await attempt('[1]'), nul = await attempt('null');
  const all = [cut, empty, notRecord, list, nul];
  check('3 A MARKER THAT IS THERE AND IS NOT A RELEASE RECORD CLOSES THE RUN TOO: text cut off mid-write, an empty file, an object with no run id, a list and a bare null each refuse both enables, write no enabled control, and read as closed and unreadable, never thrown. The disables are still written',
    all.every((x) => x.latch.state === 'unreadable' && x.enabledWrites === 0 && x.cut?.acknowledged === false && x.set !== 'wrote' && x.relThrew === null && x.rel && x.rel.unreadable === true && x.disabledWrites === 3),
    J(all.map((x) => [x.latch.state, x.enabledWrites, x.rel, x.relThrew, x.disabledWrites])));
}
{
  const rel = await attempt(JSON.stringify({ runId: RID, why: 'the deadline passed', at: 5 }));
  check('4 A RELEASE RECORD READS AS RELEASED, WITH THE WATCHDOG\'S REASON: both enables are refused as released, nothing enabled is written, the latch driver gives the reason and is not flagged unreadable, and the disables are written',
    rel.latch.state === 'released' && rel.enabledWrites === 0 && /released this run/.test(String(rel.cut?.problem)) && /released this run/.test(rel.set) && rel.rel?.why === 'the deadline passed' && rel.rel?.unreadable !== true && rel.disabledWrites === 3,
    J([rel.latch, rel.enabledWrites, rel.cut, rel.set, rel.rel, rel.disabledWrites]));
}
{
  // revision 24 (Orion 8cbb8a12, Aster 830bcfcd): a marker of ANOTHER run, or with an empty run id, is not this run's release
  const other = await attempt(JSON.stringify({ runId: 'o'.repeat(24), why: 'the deadline passed', at: 5 })), empty = await attempt(JSON.stringify({ runId: '', why: 'x', at: 5 }));
  const eb = setup(JSON.stringify({ runId: '', why: 'x' })), emptyBare = readLatch(eb.L, eb.io);          // asked with no run id to compare: an empty id is still not a release
  const all = [other, empty];
  check('5 ANOTHER RUN\'S MARKER CLOSES THIS RUN WITHOUT LENDING IT A REASON: a marker carrying another run\'s id, and one with an empty id, read as unreadable, not as released. Both enables are refused, nothing enabled is written, the latch driver answers closed and unreadable and does NOT repeat the other run\'s reason, and the disables are still written',
    all.every((x) => x.latch.state === 'unreadable' && x.enabledWrites === 0 && x.cut?.acknowledged === false && x.set !== 'wrote' && x.rel?.unreadable === true && !/deadline/.test(String(x.rel?.why)) && x.disabledWrites === 3) && /another run/.test(String(other.rel?.why)) && /another run/.test(String(other.cut?.problem)) && /another run/.test(other.set) && emptyBare.state === 'unreadable' && /names no run/.test(emptyBare.problem),
    J(all.map((x) => [x.latch, x.enabledWrites, x.rel, x.disabledWrites])));
}
console.log(`\ntest-run-files-latch: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
