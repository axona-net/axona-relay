#!/usr/bin/env node
// controller.mjs revision 3 against the cases Aster returned on revision 2 (51e2b276, c21060d0, 709b3341).
// Each case marked [A] passed preflight or passed its gate on b5a31db. Fake world; no kernel, no network, no process.
//   node ops/two-roots-measure/test-controller-r3.mjs
//   CONTROLLER=./some-other-controller.mjs node ... runs the same cases against another revision
import { world, RUN, A_ID, B_ID, ROSTER, PRE } from './test-world.mjs';
const { preflight, runOne, runSheet, gateOf, worstCaseMs, RUN0, SHEET0, baselineDigest } = await import(process.env.CONTROLLER || './controller.mjs');

let passed = 0, failed = 0; const red = [];
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else { failed++; red.push(label.split(' ')[0]); } };
const J = JSON.stringify;
const one = async (o, run = RUN, opts = {}) => { const x = world(o); let rep = null, threw = null; try { rep = await runOne(run, x.d, { now: x.now, mono: x.now, sleep: x.sleep, roster: ROSTER, ...opts }); } catch (e) { threw = String(e?.message || e); } return { ...x, rep: rep ?? { outcome: 'THREW ' + threw, gate: { ok: false, missing: [] } } }; };
const sheetOf = async (o, sheet, opts = {}) => { const x = world(o); const out = await runSheet(sheet, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE, ...opts }); return { ...x, out }; };
const names = (gate) => (gate?.missing || []).join(' | ');
const effects = (w) => w.log.filter((n) => !['stopCheck', 'betweenRuns', 'clearControl', 'linkRelease'].includes(n));

console.log('test-controller-r3: the cases returned on revision 2, as regressions');

// ── IDENTITY (Aster 51e2b276 item 1) ──
const R = ['b1-1', 'b1-2', 'b1-3', 'b2-1', 'b2-2', 'b2-3']; const RID = 'r'.repeat(24), NOW = 1_000_000;
const record = { runId: RID, relays: R.map((n) => ({ name: n })), verify: { urls: ['u'], commands: ['c'] } };
const pidOf = (n) => 100 + R.indexOf(n);
const manifest = { runId: RID, slots: Object.fromEntries(R.map((n) => [n, { pid: pidOf(n), start: 'S' + pidOf(n), side: n.startsWith('b1') ? 'A' : 'B' }])) };
const st = (n) => ({ installed: true, observationLog: true, pid: pidOf(n), startedAt: 'S' + pidOf(n), build: 'abc', slot: n, runId: RID });
const ln = (n) => ({ installed: true, meshes: 1, controlAck: true, pid: pidOf(n), startedAt: 'S' + pidOf(n), build: 'abc', slot: n, runId: RID, ackAt: NOW - 5_000, cutNodes: 0, control: { read: 'valid', enabled: false, cutNodes: 0, mtime: NOW - 6_000, runId: RID, path: '/run/link-control.json', digest: 'd'.repeat(64), challenge: 'ch-1' } });
const idOf = (n) => ROSTER.find((r) => r.name === n).id;
const base = { relays: R, record, manifest, linkControl: { path: '/run/link-control.json', digest: 'd'.repeat(64), challenge: 'ch-1' }, nodeIdOf: idOf, watchdog: { runId: RID, pid: 7 }, alive: (p) => p === 7, startOf: (p) => (p >= 100 ? 'S' + p : null), statusOf: st, linkStatusOf: ln, health: [{ name: 'b1', code: 200 }, { name: 'b2', code: 200 }], requireHealth: ['b1', 'b2'], expectBuild: 'abc', now: () => NOW };
const refuses = (o, word) => { const p = preflight({ ...base, ...o }); return p.ok === false && p.problems.some((x) => x.includes(word)); };
{
  const good = preflight(base);
  const onePid = { statusOf: (n) => ({ ...st(n), pid: 100, startedAt: 'S100' }), linkStatusOf: (n) => ({ ...ln(n), pid: 100, startedAt: 'S100' }), manifest: { runId: RID, slots: Object.fromEntries(R.map((n) => [n, { pid: 100, start: 'S100' }])) } };
  check('P1 [A] SIX NAMES ON ONE PROCESS ARE REFUSED: six distinct slot names whose status files all come from pid 100 with one start time do not pass, and the refusal names the shared process. The well-formed six pass',
    good.ok === true && good.runId === RID && refuses(onePid, 'the same process as'), J({ good: good.problems, one: preflight({ ...base, ...onePid }).problems.slice(0, 3) }));
  check('P2 [A] A START TIME IS MANDATORY: a fault-switch status with no startedAt is refused, and so is a manifest slot with no start, and a link-cut status with none',
    refuses({ statusOf: (n) => { const s = st(n); delete s.startedAt; return s; } }, 'fault-switch status carries no start time') && refuses({ linkStatusOf: (n) => { const s = ln(n); delete s.startedAt; return s; } }, 'link-cut status carries no start time')
    && refuses({ manifest: { runId: RID, slots: { ...manifest.slots, 'b1-2': { pid: 101 } } } }, 'records no start time'), J(preflight({ ...base, statusOf: (n) => { const s = st(n); delete s.startedAt; return s; } }).problems.slice(0, 2)));
  check('P3 [A] BOTH CONTROLS ATTEST THE SLOT, THE PROCESS, THE BUILD AND THE RUN: a link-cut status left by an earlier process of that slot, one naming another slot, one of another run, one of another build, one with no acknowledgement time and one acknowledged 90 s ago are each refused by name. So is a fault-switch status from another process or another run',
    refuses({ linkStatusOf: (n) => ({ ...ln(n), pid: 999, startedAt: 'S999' }) }, 'link-cut status is not from the process') && refuses({ linkStatusOf: (n) => ({ ...ln(n), slot: 'b9-9' }) }, 'link-cut status names slot')
    && refuses({ linkStatusOf: (n) => ({ ...ln(n), runId: 'q'.repeat(24) }) }, 'link-cut status is of another run') && refuses({ linkStatusOf: (n) => ({ ...ln(n), build: 'old' }) }, 'link cut of build')
    && refuses({ linkStatusOf: (n) => { const s = ln(n); delete s.ackAt; return s; } }, 'carries no time') && refuses({ linkStatusOf: (n) => ({ ...ln(n), ackAt: NOW - 90_000 }) }, 'stale')
    && refuses({ statusOf: (n) => ({ ...st(n), pid: 999, startedAt: 'S999' }) }, 'fault-switch status is not from the process') && refuses({ statusOf: (n) => ({ ...st(n), runId: 'q'.repeat(24) }) }, 'fault-switch status is of another run'), '');
  check('P4 THE MANIFEST IS THE MAPPING: no manifest, a manifest of another run, a slot the manifest does not hold, a slot whose pid now has another start, and no build named are each refused',
    refuses({ manifest: undefined }, 'no manifest') && refuses({ manifest: { ...manifest, runId: 'q'.repeat(24) } }, 'manifest belongs to another run') && refuses({ manifest: { runId: RID, slots: { ...manifest.slots, 'b2-3': undefined } } }, 'no process recorded')
    && refuses({ startOf: (p) => (p === 103 ? 'other' : p >= 100 ? 'S' + p : null) }, 'another process') && refuses({ expectBuild: null }, 'no build is named'), '');
  check('P4b SIX NODE IDS, SIX DIFFERENT 10-HEX PREFIXES (Orion e9310bbe): the two-way test matches frames by the first 10 hex of a node id, so preflight refuses two relays whose ids share that prefix, a relay with no node id, and a run given no node id source at all',
    refuses({ nodeIdOf: (n) => (n === 'b2-3' ? idOf('b1-1').slice(0, 10) + 'c'.repeat(56) : idOf(n)) }, 'shares its first 10 hex with b1-1') && refuses({ nodeIdOf: (n) => (n === 'b1-2' ? null : idOf(n)) }, 'b1-2: no node id') && refuses({ nodeIdOf: undefined }, 'no node id'), JSON.stringify(preflight({ ...base, nodeIdOf: undefined }).problems.slice(0, 2)));
}

// ── THE STATUS FILES CAN CARRY WHAT PREFLIGHT ASKS (the two preloads, run as a relay would run them, in an empty directory) ──
{
  const { mkdtempSync, readFileSync, writeFileSync, rmSync, utimesSync } = await import('node:fs'); const { tmpdir } = await import('node:os'); const { join } = await import('node:path'); const { spawnSync, execFileSync } = await import('node:child_process'); const { fileURLToPath } = await import('node:url');
  const here = fileURLToPath(new URL('.', import.meta.url)); const dir = mkdtempSync(join(tmpdir(), 'two-roots-stamp-'));
  const env = { ...process.env, TWO_ROOTS_SLOT: 'b1-2', TWO_ROOTS_RUN_ID: RID, TWO_ROOTS_BUILD: 'abc', TWO_ROOTS_FAULT_PRELOAD: '1', TWO_ROOTS_FAULT_CONTROL: join(dir, 'c.json'), TWO_ROOTS_FAULT_STATUS: join(dir, 'fault.json'), TWO_ROOTS_LINK_PRELOAD: '1', TWO_ROOTS_LINK_CONTROL: join(dir, 'l.json'), TWO_ROOTS_LINK_STATUS: join(dir, 'link.json') };
  // each child prints its own pid and its own `ps lstart`, read while it is alive, to compare with what the preload wrote
  const child = (mod) => spawnSync(process.execPath, ['--import', join(here, mod), '-e', "console.log(JSON.stringify({ pid: process.pid, start: require('node:child_process').execFileSync('ps', ['-o', 'lstart=', '-p', String(process.pid)], { encoding: 'utf8' }).trim() }))"], { cwd: dir, env, encoding: 'utf8' });
  const f = child('fault-switch.mjs'), l = child('link-cut-control.mjs');
  const rd = (p) => { try { return JSON.parse(readFileSync(join(dir, p), 'utf8')); } catch { return null; } }; const me = (c) => { try { return JSON.parse(c.stdout.trim().split('\n').pop()); } catch { return {}; } };
  const fs_ = rd('fault.json'), ls = rd('link.json'), fm = me(f), lm = me(l);
  const stamped = (s, m) => !!s && s.slot === 'b1-2' && s.runId === RID && s.build === 'abc' && s.pid === m.pid && typeof s.startedAt === 'string' && s.startedAt.length > 0 && s.startedAt === m.start;
  // the control object alone: every control read is an acknowledgement with a time
  const { createLinkCutControl } = await import('./link-cut-control.mjs'); const cpath = join(dir, 'ctl.json'); const acks = []; let t = 5_000;
  const ctl = createLinkCutControl({ controlPath: cpath, logPath: null, now: () => t, onControl: (a) => acks.push(a) });
  ctl.refresh('test'); writeFileSync(cpath, JSON.stringify({ enabled: false })); utimesSync(cpath, 2000, 2000); t = 6_000; ctl.refresh('test'); t = 7_000; ctl.refresh('test');
  check('P5 THE TWO PRELOADS WRITE THE SLOT, THE RUN, THE BUILD AND THEIR OWN START TIME: each preload, run in a directory with no kernel module, writes a status that says not installed AND carries the slot, run id and build it was started with, its pid, and the start time `ps` gives for that pid. The link-cut control reports every control read as an acknowledgement with its time: one for the missing file, one when the file appears, none when nothing changed',
    stamped(fs_, fm) && fs_.installed === false && stamped(ls, lm) && ls.installed === false && acks.length === 2 && acks[0].ackAt === 5_000 && acks[1].ackAt === 6_000 && ctl.status().ackAt === 6_000, J({ fs_, fm, ls, lm, acks, err: [f.stderr?.slice(0, 200), l.stderr?.slice(0, 200)] }));
  rmSync(dir, { recursive: true, force: true });
}

// ── PROOF (Aster 51e2b276 item 2) ──
{
  const full = await one({});
  check('G0 THE WELL-FORMED RUN STILL PASSES: every piece of evidence present, gate open, release to edge 4 000 ms and edge to root 3 000 ms',
    full.rep.outcome === 'converged' && full.rep.gate.ok === true && full.rep.releaseToEdgeMs === 4000 && full.rep.edgeToRootMs === 3000 && full.rep.withinBound === true && /^c1c1c1c1[0-9a-f]{24}$/.test(full.rep.twoWayRound), J([full.rep.outcome, names(full.rep.gate), full.rep.releaseToEdgeMs, full.rep.edgeToRootMs]));
  const same = await one({ ids: [B_ID, B_ID] });
  check('G1 [A] THE SAME ROOT ID ON BOTH SIDES IS NOT A SPLIT: two root rows, one per side, carrying one id end the run with its gate shut (as foreign-root since revision 5: one of the two claims is on a side that relay is not on). Nothing is released as a measurement',
    same.rep.outcome === 'foreign-root' && same.rep.gate.ok === false && same.rep.cleanup.ok === true, J([same.rep.outcome, same.rep.gate.ok]));
  const flip = await one({ soleFlip: true });
  check('G2 [A] THE FIRST SOLE SAMPLE IS THE ONE WATCHED: the first single-root sample names root A and every later sample names root B. The run is unstable, its gate shut, and the id kept is A',
    flip.rep.outcome === 'unstable' && flip.rep.gate.ok === false && flip.rep.soleRoot === A_ID && flip.rep.stable === false, J([flip.rep.outcome, flip.rep.soleRoot, flip.rep.gate.ok]));
  const om = await one({ assisted: undefined });
  check('G3 [A] A RELEASE THAT DOES NOT SAY IS NOT UNASSISTED: an acknowledged release with no `assisted` field leaves it unknown and the gate names the unassisted return',
    om.rep.outcome === 'converged' && om.rep.assisted === null && om.rep.gate.ok === false && names(om.rep.gate).includes('unassisted'), J([om.rep.assisted, names(om.rep.gate)]));
  const sus = await one({ suspect: { known: true } }), part = await one({ suspect: { known: true, rebinds: 0, unbound: 0 } });
  check('G4 [A] A SEPARATION CHECK WITH NO COUNTS IS NOT CLEAN: `known: true` with no rebinds, unbound or paths makes the run suspect, each missing count named; so does a check missing one count',
    sus.rep.suspect === true && sus.rep.usable === false && sus.rep.gate.ok === false && sus.rep.suspectWhy.length === 3 && part.rep.suspect === true && part.rep.suspectWhy.join().includes('paths'), J([sus.rep.suspect, sus.rep.suspectWhy, part.rep.suspectWhy]));
  const z = await one({}, { ...RUN, settleMs: 0, cleanMs: 0 }), z1 = await one({}, { ...RUN, cleanMs: 0 });
  check('G5 [A] ZERO SETTLE OR ZERO CLEAN INTERVAL OPENS NO GATE: a run with both at zero, or the clean interval alone at zero, reads converged and its gate names the watch',
    z.rep.outcome === 'converged' && z.rep.gate.ok === false && names(z.rep.gate).includes('longer than zero') && z1.rep.gate.ok === false && names(z1.rep.gate).includes('longer than zero'), J([z.rep.outcome, names(z.rep.gate)]));
  const rd = await one({ roundsDiffer: true });
  check('G6 [A] TWO DIRECTIONS ON TWO ROUNDS ARE NOT ONE HAND-OVER: a frame from A to B on the completed round and a frame from B to A on another round do not count, and the gate names it',
    rd.rep.outcome === 'converged' && rd.rep.twoWayFrames === false && rd.rep.gate.ok === false && names(rd.rep.gate).includes('both directions'), J([rd.rep.twoWayFrames, names(rd.rep.gate)]));
}

// ── AUTHORITY AND CLEAN-UP (Aster 51e2b276 item 3) ──
const R0 = { ...RUN0 }, APPROVAL = { run: '0', runId: RID, by: 'David', baseline: baselineDigest(PRE) };
{
  const two = await sheetOf({}, { runs: [RUN, { ...RUN, id: '1' }], wallBudgetMs: 1e12 });
  const bare = await sheetOf({}, { runs: [RUN], wallBudgetMs: 1e12, approval: APPROVAL });
  const unapproved = await sheetOf({}, { runs: [R0], ...SHEET0 }), wrongRun = await sheetOf({}, { runs: [R0], ...SHEET0, approval: { ...APPROVAL, runId: 'q'.repeat(24) } });
  check('S1 [A] REAL MODE IS ONE APPROVED RUN 0, REFUSED BEFORE ANY EFFECT: a sheet of two runs with no gate or readback mark on run 0 is refused and no driver is called. So is a single run 0 without those marks, one with no approval, and one approved for another run id',
    [two, bare, unapproved, wrongRun].every((x) => x.out.ended === 'refused' && x.out.runs.length === 0 && effects(x.w).length === 0 && x.out.clearance?.ok === false), J([two, bare, unapproved, wrongRun].map((x) => [x.out.ended, x.out.problems, effects(x.w).length])));
  const ok = await sheetOf({}, { runs: [R0], ...SHEET0, approval: APPROVAL });
  check('S2 THE APPROVED RUN 0 RUNS AND CLEARS: one run, gate open, sheet ended at readback, last clean-up acknowledged, clearance given',
    ok.out.ended === 'readback' && ok.out.runs.length === 1 && ok.out.runs[0].gate.ok === true && ok.out.finalCleanup.ok === true && ok.out.clearance?.ok === true, J([ok.out.ended, ok.out.clearance, ok.out.runs[0] && names(ok.out.runs[0].gate)]));
  const nack = await sheetOf({ finalReleaseNack: true }, { runs: [R0], ...SHEET0, approval: APPROVAL });
  check('S3 [A] A LAST CLEAN-UP THAT IS NOT ACKNOWLEDGED IS THE RESULT: run 0 passes its gate, then the sheet\'s own final release is not acknowledged. The sheet ends as cleanup-failed, keeps `readback` as what it had been, and clears nothing',
    nack.out.ended === 'cleanup-failed' && nack.out.priorEnded === 'readback' && nack.out.finalCleanup.ok === false && nack.out.clearance?.ok === false && nack.out.clearance?.why?.join().includes('clean-up'), J([nack.out.ended, nack.out.priorEnded, nack.out.clearance]));
  const sim = await sheetOf({}, { runs: [RUN, { ...RUN, id: '1' }], wallBudgetMs: 1e12 }, { mode: 'sim' });
  check('S4 MANY RUNS ONLY WHEN THE CALLER SAYS SIM, AND A SIM CLEARS NOTHING: the same two-run sheet runs to its end under mode sim, and its clearance is refused by name',
    sim.out.ended === 'complete' && sim.out.runs.length === 2 && sim.out.mode === 'sim' && sim.out.clearance?.ok === false && sim.out.clearance?.why?.[0]?.includes('sim'), J([sim.out.ended, sim.out.runs.length, sim.out.clearance]));
}

// ── TIMING AND STOPS (Aster c21060d0) ──
{
  const ns = await one({ noStopDriver: true }), nss = await sheetOf({ noStopDriver: true }, { runs: [R0], ...SHEET0, approval: APPROVAL });
  check('T1 [A] NO STOP DRIVER, NO RUN: a run handed no stop check makes no driver call and ends as error; a sheet handed none is refused',
    ns.rep.outcome === 'error' && effects(ns.w).length === 0 && ns.rep.gate.ok === false && nss.out.ended === 'refused' && effects(nss.w).length === 0, J([ns.rep.outcome, ns.rep.error, effects(ns.w), nss.out.ended]));
  const se = await one({ stopIn: 'evidence' }), sr = await one({ stopIn: 'reconcile' }), ss = await one({ stopIn: 'suspect' });
  const after = (w, name) => w.log.slice(w.log.indexOf(name) + 1).filter((n) => n !== 'stopCheck');
  check('T2 [A] A STOP THAT APPEARS DURING THE EVIDENCE READ IS ASKED BEFORE THE NEXT CALL: a stop first visible inside evidence() ends the run as stopped with no reconcile and no suspect call after it. One appearing inside reconcile() stops before suspect, and one inside the last call, suspect(), still makes the run stopped and shuts its gate',
    se.rep.outcome === 'stopped' && after(se.w, 'evidence').length === 0 && sr.rep.outcome === 'stopped' && after(sr.w, 'reconcile').length === 0 && ss.rep.outcome === 'stopped' && ss.rep.gate.ok === false, J([se.rep.outcome, after(se.w, 'evidence'), sr.rep.outcome, after(sr.w, 'reconcile'), ss.rep.outcome]));
  const WALL = 1_800_000;
  const slow = await sheetOf({ costMs: { evidence: 2_000_000 } }, { runs: [R0], ...SHEET0, approval: APPROVAL });
  const r = slow.out.runs[0];
  check(`T3 [A] THE BOUND IS A DEADLINE: a run whose evidence read takes 2 000 s of clock ends as deadline, not converged. Its gate is shut and names the bound (${worstCaseMs(RUN) / 1000} s for this run, clean-up reserve apart), the sheet ends there on a 1 800 s wall, and nothing is cleared. Both controls are off`,
    r?.outcome === 'deadline' && r.gate.ok === false && names(r.gate).includes('enforced bound') && r.withinBound === false && slow.out.ended === 'deadline' && slow.out.clearance?.ok === false && !slow.w.frameOn && !slow.w.linkCut && !slow.w.log.includes('reconcile'), J([r?.outcome, r?.elapsedMs, slow.out.ended, slow.out.clearance]));
  const edge = await one({ edgeAfterMs: 600_001, costMs: { edgeRestored: 1 } });
  check('T4 [A] AN ANSWER AFTER THE BUDGET HAS NOT MET THE BUDGET: with a 600 000 ms edge budget, an edge first reported by a call that returns at 600 001 ms is a timeout with no edge time, not a pass',
    edge.rep.outcome === 'timeout' && edge.rep.releaseToEdgeMs === null && edge.rep.timeoutAt === 'no edge between the groups' && edge.rep.gate.ok === false, J([edge.rep.outcome, edge.rep.releaseToEdgeMs, edge.rep.timeoutAt]));
  const late = await one({ breakAt: 59_999, costMs: { separated: 2 } }, { ...RUN, checkMs: 60_000 });
  check('T5 A FAULT SEEN LATE IS STILL A FAULT: a separation found broken by a check that returns after the cut hold has run out still ends the run as separation-broken',
    late.rep.outcome === 'separation-broken', J([late.rep.outcome]));
  // real clock, real timers: a driver that never returns, and one that returns after the run has been handed back
  const FAST = { id: '0', kind: 'check', fault: {}, setupMs: 100, cutMs: 40, checkMs: 20, edgeBudgetMs: 200, budgetMs: 200, settleMs: 30, cleanMs: 30, probeMs: 100, cleanupMs: 200, pollMs: 10 };
  const hang = world({ real: true, hangAt: 'evidence', edgeAfterMs: 20, healAfterMs: 20 }); const t0 = performance.now();
  const hrep = await runOne(FAST, hang.d, { now: hang.now, mono: hang.now, sleep: hang.sleep, hard: true }); const took = performance.now() - t0;
  const slowEv = world({ real: true, lateMs: 1500, edgeAfterMs: 20, healAfterMs: 20 });
  const lrep = await runOne(FAST, slowEv.d, { now: slowEv.now, mono: slowEv.now, sleep: slowEv.sleep, hard: true }); const stepsAtReturn = lrep.steps.length, snap = J(lrep);
  await new Promise((res) => setTimeout(res, 1700));
  check(`T6 [A] A DRIVER THAT DOES NOT RETURN IS ABANDONED AT THE DEADLINE, AND A LATE ANSWER WRITES NOTHING (real clock, hard mode): an evidence read that never returns ends the run as deadline inside its ${worstCaseMs(FAST)} ms bound (took ${Math.round(took)} ms) with both controls off and acknowledged. An evidence read that answers 1.5 s later, after the run was handed back, changes no field of the report`,
    hrep.outcome === 'deadline' && took < worstCaseMs(FAST) + 300 && hrep.cleanup?.ok === true && !hang.w.frameOn && !hang.w.linkCut && hrep.gate.ok === false
    && lrep.outcome === 'deadline' && lrep.steps.length === stepsAtReturn && J(lrep) === snap && lrep.evidenceComplete === null, J([hrep.outcome, Math.round(took), hrep.cleanup, lrep.outcome]));
}

// ── THE READER (Aster 709b3341) ──
{
  const goodRec = { exactUnion: true, unionSource: 'winner', freshReplayFull: true, readerHeldRoot: false, rootsDuringReplay: 1, rootsAfterReader: 1 };
  const held = await one({ reconcile: { ...goodRec, readerHeldRoot: true, rootsDuringReplay: 2 } }), afterR = await one({ reconcile: { ...goodRec, rootsAfterReader: 2 } }), unsaid = await one({ reconcile: { exactUnion: true, unionSource: 'winner', freshReplayFull: true } });
  check('R1 [A] A FULL REPLAY BESIDE A SECOND CLAIM OPENS NO GATE: a reader that read every id once while it held a root of its own fails the gate by name. So does a second claim after the reader left, and so does a reconciliation that does not say how many roots stood',
    [held, afterR, unsaid].every((x) => x.rep.outcome === 'converged' && x.rep.gate.ok === false && names(x.rep.gate).includes('no second root')), J([held, afterR, unsaid].map((x) => names(x.rep.gate))));
  const fromReader = await one({ reconcile: { ...goodRec, unionSource: 'reader' } }), noSrc = await one({ reconcile: { ...goodRec, unionSource: undefined } });
  check('R2 [A] THE UNION IS READ FROM THE ROOT, NOT INFERRED FROM THE READER: an exact union whose source is the reader\'s keys, or is not named, fails the gate by name',
    [fromReader, noSrc].every((x) => x.rep.gate.ok === false && names(x.rep.gate).includes('read from the root itself')), J([names(fromReader.rep.gate)]));
}
console.log(`\ntest-controller-r3: ${passed} passed, ${failed} failed${red.length ? ' (red: ' + red.join(' ') + ')' : ''}`);
process.exit(failed ? 1 : 0);
