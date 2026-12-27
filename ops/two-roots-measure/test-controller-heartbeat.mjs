// two-roots-measure / test-controller-heartbeat.mjs
// controller-heartbeat.mjs on fakes, each beat read back through release-watchdog.mjs's own decide().
import { makeHeartbeat } from './controller-heartbeat.mjs';
import { decide, watchdogFiles } from './release-watchdog.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, RUN = 'run-20261227-a', L = { dir: '/run', linkControl: (s) => `/run/link-${s}.json`, faultControl: '/run/fault.json' };
const world = () => { const w = { t: 1_000_000, files: new Map(), writes: 0, failNext: false };
  w.io = { read: (p) => { if (!w.files.has(p)) throw new Error('ENOENT'); return w.files.get(p); }, now: () => w.t, mono: () => w.t };
  w.write = (p, text) => { if (w.failNext) { w.failNext = false; throw new Error('ENOSPC: no space left'); } w.writes++; w.files.set(p, text); };
  w.hb = makeHeartbeat({ L, runId: RUN, write: w.write, now: () => w.t });
  w.beat = { key: null, seenAt: w.t }; w.armedAt = w.t;
  w.look = () => decide(L, w.io, { runId: RUN, armedAt: w.armedAt, deadlineAt: w.armedAt + 1_140_000, heartbeatMaxMs: 90_000, beat: w.beat });
  return w; };
console.log('test-controller-heartbeat: the file the release watchdog watches (fakes)');

{ // 1 the shape, and the watchdog's own reading of it
  const w = world(); const b1 = w.hb.beat(), f1 = JSON.parse(w.files.get(watchdogFiles(L).heartbeat)); const d1 = w.look();
  w.t += 10_000; const b2 = w.hb.beat(), f2 = JSON.parse(w.files.get(w.hb.path));
  check('1 A BEAT IS { runId, at, n } AT THE WATCHDOG\'S OWN PATH, AND n RISES: the first beat writes n 1 with this run\'s id and the clock\'s time to the path the watchdog reads; the watchdog\'s own decide() reads it as a fresh heartbeat; ten seconds later the second writes n 2 with the new time',
    b1.ok === true && J(f1) === J({ runId: RUN, at: 1_000_000, n: 1 }) && w.hb.path === '/run/controller-heartbeat.json' && d1.act === 'wait' && d1.why === 'heartbeat fresh' && b2.n === 2 && J(f2) === J({ runId: RUN, at: 1_010_000, n: 2 }),
    J([b1, f1, d1, b2, f2]));
}
{ // 2 kept beating, the watchdog waits; stopped, it releases at the limit and not before
  const w = world(); let acts = [];
  for (let i = 0; i < 60; i++) { if (w.hb.due()) w.hb.beat(); acts.push(w.look().act); w.t += 1_000; }
  const writesWhileAlive = w.writes; w.hb.stop(); const after = w.hb.beat();
  let releasedAt = null; for (let i = 0; i < 200 && releasedAt === null; i++) { const d = w.look(); if (d.act === 'release') releasedAt = w.t; else w.t += 1_000; }
  check('2 A BEAT WHEN DUE KEEPS THE WATCHDOG WAITING, AND A STOPPED HEARTBEAT RELEASES AT 90 s: looked at every second for a minute with a beat whenever one is due, the heartbeat is written 6 times and the watchdog waits at every look. After stop() a beat writes nothing and says so, and the watchdog releases 90 s after the last beat it saw change, not sooner',
    acts.every((a) => a === 'wait') && writesWhileAlive === 6 && after.ok === false && /stopped/.test(after.error) && w.writes === 6 && releasedAt === 1_050_000 + 90_000,
    J([acts.filter((a) => a !== 'wait').length, writesWhileAlive, after, w.writes, releasedAt]));
}
{ // 3 a failed write
  const w = world(); w.hb.beat(); w.t += 10_000; w.failNext = true; const bad = w.hb.beat(), dueAfter = w.hb.due(), lastAfter = w.hb.last(); const next = w.hb.beat(), f = JSON.parse(w.files.get(w.hb.path));
  check('3 A WRITE THAT FAILS IS REPORTED AND IS NOT A BEAT: the failed beat returns ok false with the writer\'s error, the last good beat is still the first, a beat is still due, and the next beat writes n 3: a number is never used twice',
    bad.ok === false && /ENOSPC/.test(bad.error) && bad.n === 2 && dueAfter === true && J(lastAfter) === J({ n: 1, at: 1_000_000 }) && next.ok === true && next.n === 3 && f.n === 3, J([bad, dueAfter, lastAfter, next, f]));
}
{ // 4 due, and construction
  const w = world(); const d0 = w.hb.due(); w.hb.beat(); const d1 = w.hb.due(); w.t += 9_999; const d2 = w.hb.due(); w.t += 1; const d3 = w.hb.due(); w.hb.stop(); const d4 = w.hb.due();
  const bad = (o) => { try { makeHeartbeat({ L, runId: RUN, write: () => {}, ...o }); return false; } catch { return true; } };
  check('4 DUE AT 10 s AND NOT AT 9.999, AND NOTHING IS GUESSED: a beat is due before the first, not straight after it, not 9,999 ms later, and is at 10,000 ms; never after stop(). A heartbeat with no run directory, no run id, no writer or no interval is not made',
    d0 === true && d1 === false && d2 === false && d3 === true && d4 === false && bad({ L: {} }) && bad({ runId: '' }) && bad({ write: null }) && bad({ everyMs: 0 }) && !bad({}), J([d0, d1, d2, d3, d4]));
}
console.log(`\ntest-controller-heartbeat: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
