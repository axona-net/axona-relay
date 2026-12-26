#!/usr/bin/env node
// Local validation of testnet-drivers.mjs on fixture text and fake probes. No file outside
// this test, no process, no network.   node ops/two-roots-measure/test-testnet-drivers.mjs
import { readRunRows, makeStopCheck, betweenRunsCheck, countRebindsInHold } from './testnet-drivers.mjs';
import { scoreRounds, summarize, faultSummary } from './score.mjs';
let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const T0 = Date.UTC(2026, 11, 24, 12, 0, 0); const TOPIC = 'aaaaaaaaaaaa', CORR = 'c1c1c1c1';
const obs = (dt, ev, ctx = {}) => JSON.stringify({ obsAt: T0 + dt, ev: 'pubsub:' + ev, ctx: { topic: TOPIC, corr: CORR, ...ctx } });
const stamp = (dt) => { const d = new Date(T0 + dt); const p = (n) => String(n).padStart(2, '0'); return `[${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())} ${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}]`; };
const logl = (dt, ev, ctx = {}) => `${stamp(dt)} pubsub:${ev} ${JSON.stringify({ topic: TOPIC, corr: CORR, ...ctx })}`;
const files = {
  'b1-1.obs': [obs(-90_000, 'merge-offer', { corr: 'old0old0' }), obs(1000, 'merge-offer'), obs(1400, 'merge-frame'), obs(2600, 'merge-step5'), 'not json at all'].join('\n'),
  'b1-1.log': [logl(1000, 'merge-offer'), logl(2600, 'merge-step5'), 'a line that is not a row'].join('\n'),
  'b1-1.fault': [JSON.stringify({ at: T0 + 1200, action: 'delay', type: 'pubsub:replayup', to: 'bbbbbbbbbb', topic: TOPIC, corr: CORR }), JSON.stringify({ at: T0 + 1400, action: 'release', type: 'pubsub:replayup', to: 'bbbbbbbbbb', topic: TOPIC, corr: CORR, delayMs: 200 }), JSON.stringify({ at: T0 - 90_000, action: 'drop', why: 'loss', type: 'pubsub:mergeoffer', to: 'bbbbbbbbbb', topic: TOPIC })].join('\n'),
  'b1-1.link': [JSON.stringify({ at: T0 + 10, action: 'cut', node: 'bbbbbbbbbb', via: 'poll' }), '{broken'].join('\n'),
  'b2-1.obs': '',                                                    // the observation log exists and is EMPTY for this run
  'b2-1.log': [logl(1500, 'merge-frame-applied', { sincePrevMs: 400 }), logl(3000, 'merge-complete')].join('\n'),
  'b2-1.fault': '', 'b2-1.link': '',
  'b2-2.log': '', 'b2-2.fault': '', 'b2-2.link': '',                 // and b2-2.obs does not exist
};
const read = (p) => { if (!(p in files)) { const e = new Error('no such file'); e.code = 'ENOENT'; throw e; } return files[p]; };
const rel = (n) => ({ name: n, logPath: `${n}.log`, obsPath: `${n}.obs`, faultPath: `${n}.fault`, linkPath: `${n}.link` });
console.log('test-testnet-drivers: the log reader and the stop-condition reader (fixture text, fake probes)');

const r = readRunRows({ relays: [rel('b1-1'), rel('b2-1'), rel('b2-2')], read, from: T0, to: T0 + 60_000 });
check('1 ONE SOURCE PER RELAY, AND IT IS NAMED: a relay with observation rows is read from them (millisecond times) and its relay log is not added on top; a relay whose observation log is empty for the run falls back to its own log (whole seconds) and that is a named problem. Rows from before the run are left out of every file',
  r.sources['b1-1'].kernelRows === 'observation' && r.sources['b1-1'].n === 3 && r.sources['b2-1'].kernelRows === 'log-stamp' && r.sources['b2-1'].n === 2 && r.rows.length === 5 && r.rows.every((x) => x.ctx.corr === CORR) && r.faultRows.length === 2 && r.linkRows.length === 1 && r.problems.some((p) => p.startsWith('b2-1: no observation rows')), JSON.stringify({ sources: r.sources, rows: r.rows.length, fault: r.faultRows.length, link: r.linkRows.length }));
check('2 NOTHING MISSING IS SILENT: a file that does not exist, a relay with no kernel rows from either log, and lines that do not parse are each a named problem, and the result is marked not complete',
  r.complete === false && r.problems.some((p) => p === 'b2-2: observation log not readable (ENOENT)') && r.problems.some((p) => p === 'b2-2: NO kernel rows in the run from either log') && r.problems.some((p) => p === 'b1-1 link-cut log: 1 line(s) did not parse') && r.sources['b2-2'].kernelRows === 'none', JSON.stringify(r.problems));
{
  const rounds = scoreRounds(r.rows), s = summarize(rounds), f = faultSummary(r.faultRows);
  check('3 THE ROWS ARE THE SCORER\'S ROWS: read straight into score.mjs they give ONE round, completed, and the fault rows give one delayed frame released after its 200 ms and none erased',
    rounds.length === 1 && s.completed === 1 && f.delay.frames === 1 && f.delay.released === 1 && f.erasure.frames === 0, JSON.stringify({ rounds: rounds.length, completed: s.completed, f: [f.delay, f.erasure] }));
}
{
  const clean = readRunRows({ relays: [rel('b1-1')], read: (p) => (p === 'b1-1.link' ? JSON.stringify({ at: T0 + 10, action: 'cut' }) : files[p].split('\n').filter((l) => !/^not json|^a line that/.test(l)).join('\n')), from: T0, to: T0 + 60_000 });
  check('4 A CLEAN READ SAYS SO: one relay, every file present, observation rows in the run, every line parsing: no problems and complete', clean.complete === true && clean.problems.length === 0, JSON.stringify(clean.problems));
}
// DRIVER 3
const world = (o = {}) => { const w = { t: 0, start: { 11: 'Thu Dec 24 12:00:00 2026', 12: 'Thu Dec 24 12:00:01 2026' }, health: [{ name: 'testnet-b1', code: 200 }, { name: 'testnet-b2', code: 200 }], load: 8, zero: 0, stop: false, ...o }; return w; };
const mk = (w) => makeStopCheck({ manifest: [{ slot: 'b1-1', pid: 11, startedAt: 'Thu Dec 24 12:00:00 2026' }, { slot: 'b1-2', pid: 12, startedAt: 'Thu Dec 24 12:00:01 2026' }], startOf: (pid) => w.start[pid] ?? null, health: () => { if (w.healthThrows) throw new Error('timeout'); return w.health; }, requireHealth: ['testnet-b1', 'testnet-b2'], load: () => w.load, zeroRootMs: () => w.zero, userStop: () => w.stop, now: () => w.t, sheetStartedAt: 0 });
{
  const w = world(), c = mk(w); const quiet = await c();
  delete w.start[12]; const gone = await c(); w.start[12] = 'Thu Dec 24 13:30:00 2026'; const reused = await c();
  check('5 A RELAY EXIT STOPS THE SHEET, AND A REUSED PID IS AN EXIT: with both relays up, health 200 and load 8 the check is silent. A pid that is gone is named with its slot. A pid that is alive under a DIFFERENT start time is also an exit',
    quiet === null && gone === 'relay b1-2 exited (pid 12 is gone)' && reused === 'relay b1-2 exited (pid 12 now belongs to another process)', JSON.stringify({ quiet, gone, reused }));
}
{
  const w = world(), c = mk(w); w.health = [{ name: 'testnet-b1', code: 200 }, { name: 'testnet-b2', code: 0 }]; const bad = await c();
  w.health = [{ name: 'testnet-b1', code: 200 }]; w.healthThrows = true; const thrown = await c();
  check('6 BRIDGE HEALTH: a check that is not 200 is named with its bridge and its code, and a health read that fails is a stop, not a pass', bad === 'bridge testnet-b2 health is 0, not 200' && thrown === 'bridge health could not be read (timeout)', JSON.stringify({ bad, thrown }));
}
{
  const w = world({ load: 70 }), c = mk(w); const first = await c(); w.t = 119_000; const before = await c(); w.load = 20; const reset = await c(); w.load = 70; w.t = 130_000; const again = await c(); w.t = 251_000; const fired = await c();
  const w2 = world({ load: NaN }); const unread = await mk(w2)();
  check('7 LOAD ABOVE 60 FOR TWO MINUTES, NOT FOR A MOMENT: a load of 70 does not stop at once or at 119 s; a reading back under 60 starts the clock again; 121 s of unbroken high load stops. A load that cannot be read is a stop',
    first === null && before === null && reset === null && again === null && typeof fired === 'string' && fired.includes('above 60 for 121 s') && unread === "this Mac's load could not be read", JSON.stringify({ first, before, reset, again, fired, unread }));
}
{
  const w = world({ zero: 301_000 }); const zero = await mk(w)();
  const w3 = world(); const c3 = mk(w3); w3.t = 3_600_000; const sheet = await c3();
  const w4 = world({ stop: true }); delete w4.start[11]; const user = await mk(w4)();
  const p0 = await betweenRunsCheck({ ping: () => ({ sent: 10, received: 10 }) }), p1 = await betweenRunsCheck({ ping: () => ({ sent: 10, received: 9 }) }), p2 = await betweenRunsCheck({ ping: () => { throw new Error('no route'); } }), p3 = await betweenRunsCheck({ ping: () => ({ sent: 0, received: 0 }) });
  check('8 THE REST OF THE SHEET\'S STOPS: a probe topic with no root for over 5 minutes; 60 minutes of sheet; David\'s stop, which is reported first even when something else is also wrong. Between runs, ten of ten pings to the gateway passes, ONE lost ping stops, and a ping that cannot run or sends nothing is a stop',
    zero === 'a probe topic has had no root for 301 s' && sheet === '60 minutes of sheet have passed' && user === 'David said stop' && p0 === null && p1 === 'this Mac lost 1 of 10 pings to its own gateway' && p2 === 'the gateway ping could not be run (no route)' && p3 === 'the gateway ping sent nothing', JSON.stringify({ zero, sheet, user, p0, p1, p2, p3 }));
}
{
  const rows = [{ at: 100, action: 'cut', via: 'poll' }, { at: 5000, action: 'cut', via: 'bind', relay: 'b1-1' }, { at: 5001, action: 'cut', via: 'bind', relay: 'b2-1' }, { at: 70_000, action: 'cut', via: 'bind' }, { at: 6000, action: 'door', what: 'dial-refused', via: 'bind' }, { action: 'cut', via: 'bind' }];
  check('9 RE-BINDS INSIDE THE HOLD ARE COUNTED, AND ONLY THOSE: of six link-cut rows, the two cuts made at a bind inside the 60 s hold count. The cut made by the poll, the bind after the hold, a door row and a row with no time do not',
    countRebindsInHold(rows, 0, 60_000) === 2 && countRebindsInHold(rows, 0, 4000) === 0 && countRebindsInHold([], 0, 60_000) === 0, String(countRebindsInHold(rows, 0, 60_000)));
}
{ // 10 Aster 0a370861 point 3
  const mixed = readRunRows({ relays: [rel('b1-1')], read, from: T0, to: T0 + 60_000 });   // b1-1.obs holds three valid rows and the line `not json at all`
  const w = world(), c = mk(w); w.health = []; const empty = await c(); w.health = [{ name: 'testnet-b1', code: 200 }]; const partial = await c(); w.health = null; const none = await c();
  let noNames = null, noManifest = null;
  try { makeStopCheck({ manifest: [{ slot: 'a', pid: 1, startedAt: 'x' }], startOf: () => 'x', health: () => [], requireHealth: [], load: () => 1 }); } catch (e) { noNames = e.message; }
  try { makeStopCheck({ manifest: [], startOf: () => 'x', health: () => [], requireHealth: ['b'], load: () => 1 }); } catch (e) { noManifest = e.message; }
  check('10 EVIDENCE GAPS AND EMPTY ANSWERS ARE FAILURES (Aster 0a370861, 3): a valid observation row beside a line that is not JSON is NOT complete, and the bad line is counted and named. An EMPTY health list stops the sheet; so does one of the two named results missing, and a health driver that returns no list. A stop check built with no health named, or with an empty manifest, is refused at construction',
    mixed.complete === false && mixed.problems.includes('b1-1 observation log: 1 line(s) did not parse') && mixed.sources['b1-1'].n === 3
    && empty === 'bridge testnet-b1 health gave no result' && partial === 'bridge testnet-b2 health gave no result' && none === 'bridge health returned no list' && /requireHealth/.test(noNames || '') && /manifest/.test(noManifest || ''),
    JSON.stringify({ mixed: [mixed.complete, mixed.problems], empty, partial, none, noNames, noManifest }));
}
{ // 11 revision 3 (Aster c21060d0, 51e2b276): the gateway inside a run; a manifest that names processes
  const w = world(); let pings = 0, lose = false;
  const args = { manifest: [{ slot: 'b1-1', pid: 11, startedAt: 'Thu Dec 24 12:00:00 2026' }, { slot: 'b1-2', pid: 12, startedAt: 'Thu Dec 24 12:00:01 2026' }], startOf: (pid) => w.start[pid] ?? null, health: () => w.health, requireHealth: ['testnet-b1', 'testnet-b2'], load: () => w.load, now: () => w.t, sheetStartedAt: 0 };
  const c = makeStopCheck({ ...args, ping: async () => { pings++; return { sent: 10, received: lose ? 9 : 10 }; }, pingEveryMs: 30_000 });
  const a = await c(); w.t = 10_000; const b = await c(); const afterTwo = pings; w.t = 30_000; lose = true; const d3 = await c();
  const bad = (manifest) => { try { makeStopCheck({ ...args, manifest }); return null; } catch (e) { return e.message; } };
  const noStart = bad([{ slot: 'b1-1', pid: 11 }]), shared = bad([{ slot: 'b1-1', pid: 11, startedAt: 'x' }, { slot: 'b1-2', pid: 11, startedAt: 'x' }]);
  check('11 THE GATEWAY IS ASKED INSIDE A RUN, AND A MANIFEST NAMES PROCESSES (revision 3): with a ping wired, the stop check asks this Mac\'s gateway on its first call and then at most every 30 s (two calls 10 s apart make ONE ping), and one lost ping of ten is a stop that says so. A manifest row with no start time, and two rows naming one process, are refused at construction',
    a === null && b === null && afterTwo === 1 && pings === 2 && d3 === 'this Mac lost 1 of 10 pings to its own gateway' && /no start time/.test(noStart || '') && /one process/.test(shared || ''), JSON.stringify({ a, b, afterTwo, pings, d3, noStart, shared }));
}
console.log(`\ntest-testnet-drivers: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
