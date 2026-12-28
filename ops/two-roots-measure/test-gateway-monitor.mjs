// two-roots-measure / test-gateway-monitor.mjs
// gateway-monitor.mjs on a manual clock and in-memory files. No packet is sent: the burst is a fake.
import { makeGatewayMonitor, readGateway, gatewayStop, gatewayStatus, cycleFits } from './gateway-monitor.mjs';
import { layout } from './run-files.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, RID = 'r'.repeat(24), OLD = 'o'.repeat(24), MAX = 30_000;
const err = (code) => Object.assign(new Error(`${code}: simulated`), { code });
const world = () => { const L = layout('/run', ['b1-1']), files = new Map(), w = { L, files, t: 1_800_000_000_000, bursts: [], writes: 0, readThrows: null };
  w.io = { read: (p) => { if (w.readThrows) throw w.readThrows; if (!files.has(p)) throw err('ENOENT'); return files.get(p); }, writeAtomic: (p, t) => { files.set(p, t); w.writes++; }, now: () => w.t };
  // each burst takes 3 s of the clock and answers the next scripted result (default: ten of ten)
  w.ping = async (n) => { w.t += 3000; const r = w.bursts.length ? w.bursts.shift() : 'ok'; if (r === 'throw') throw new Error('ping: sendto: No route to host'); if (r === 'ok') return { sent: n, received: n }; return r; };
  w.mon = (runId = RID) => makeGatewayMonitor({ L, runId, io: w.io, ping: w.ping });
  w.status = () => JSON.parse(files.get(gatewayStatus(L)));
  w.read = (mem = null, runId = RID) => readGateway(L, w.io, { runId, maxAgeMs: MAX, mem });
  return w; };
console.log('test-gateway-monitor: the gateway check that runs apart from the controller (fakes, a manual clock)');

{ // 1 an observation, and the age rule
  const w = world(), m = w.mon(); const none = w.read();
  const a = await m.observe(), fresh = w.read(); w.t += 29_000; const still = w.read(); w.t += 2000; const stale = w.read();
  const b = await m.observe(), again = w.read();
  check('1 ONE COMPLETED BURST IS ONE OBSERVATION, AND IT AGES: before any burst the reading is "no status" and not ok. A burst of ten of ten publishes seq 1 with its start, its finish 3 s later, the counts, ok, and no first failure; the reading is ok. 29 s after the finish it is still ok; 31 s after, it is not: the limit is the age of a COMPLETED observation. The next burst is seq 2 and reads ok again',
    none.ok === false && /no gateway status/.test(none.why) && a.seq === 1 && a.finishedAt - a.startedAt === 3000 && a.sent === 10 && a.received === 10 && a.ok === true && a.firstFailure === null && fresh.ok === true && still.ok === true && stale.ok === false && /old/.test(stale.why) && b.seq === 2 && again.ok === true && again.seq === 2,
    J([none, a, fresh, still, stale, b, again]));
}
{ // 2 sticky first failure
  const w = world(), m = w.mon(); w.bursts = ['ok', { sent: 10, received: 9 }, 'ok', 'ok'];
  await m.observe(); const bad = await m.observe(), r1 = w.read(); const good = await m.observe(), r2 = w.read(); await m.observe(); const r3 = w.read();
  const t = world(), mt = t.mon(); t.bursts = ['throw', 'ok']; const thrown = await mt.observe(); await mt.observe(); const rt = t.read();
  const s = world(), ms = s.mon(); s.bursts = [{ sent: 7, received: 7 }, 'ok']; await ms.observe(); await ms.observe(); const rs = s.read();
  check('2 A MISSED BAD BURST CANNOT BE ERASED BY A GOOD ONE: one ping lost at burst 2 is the first failure. Burst 3 is ten of ten and says ok for itself, and the status still carries the failure of burst 2; the reading is not ok after it, nor after burst 4, and names burst 2. The same when a burst could not be run at all, and when it sent seven of ten',
    bad.ok === false && bad.firstFailure?.seq === 2 && r1.ok === false && good.ok === true && good.firstFailure?.seq === 2 && r2.ok === false && /burst 2/.test(r2.why) && r3.ok === false && /burst 2/.test(r3.why)
      && thrown.ok === false && thrown.sent === null && rt.ok === false && /burst 1/.test(rt.why) && /could not be run/.test(rt.why) && rs.ok === false && /sent 7 of 10/.test(rs.why),
    J([bad, r1, good, r2, r3, thrown, rt, rs]));
}
{ // 3 what a reader refuses
  const mk = async (mut) => { const w = world(), m = w.mon(); await m.observe(); const s = w.status(); w.files.set(gatewayStatus(w.L), typeof mut === 'function' ? J(mut(s, w)) : mut); return w.read(); };
  const otherRun = await mk((s) => ({ ...s, runId: OLD })), future = await mk((s, w) => ({ ...s, startedAt: w.t + 60_000, finishedAt: w.t + 63_000 })), incomplete = await mk((s) => { const { finishedAt, ...rest } = s; return rest; }), noCounts = await mk((s) => ({ ...s, received: undefined }));
  const backwards = await mk((s) => ({ ...s, finishedAt: s.startedAt - 1 })), cutOff = await mk('{"runId": "rrr'), notObj = await mk('[1]'), lyingOk = await mk((s) => ({ ...s, received: 9, ok: true }));
  const eio = world(); await eio.mon().observe(); eio.readThrows = err('EIO'); const unreadable = eio.read();
  // regressing: this reader saw seq 3, then the file shows seq 2 again
  const g = world(), mg = g.mon(), mem = { seq: null, finishedAt: null }; await mg.observe(); await mg.observe(); const two = g.status(); await mg.observe(); const at3 = g.read(mem); g.files.set(gatewayStatus(g.L), J(two)); const regress = g.read(mem);
  const all = [otherRun, future, incomplete, noCounts, backwards, cutOff, notObj, lyingOk, unreadable, regress];
  check('3 STALE, FUTURE, INCOMPLETE, WRONG-RUN AND REGRESSING EVIDENCE IS REFUSED: a status of another run, one stamped in the future, one with no finish, one with no count, one that finished before it started, text cut off mid-write, a list, one that says ok beside nine of ten, a file that cannot be read, and a seq that went back from 3 to 2 at a reader that had seen 3: none reads ok, and each says why',
    all.every((x) => x.ok === false && typeof x.why === 'string' && x.why.length > 0) && /another run/.test(otherRun.why) && /future/.test(future.why) && /not a status|incomplete/.test(incomplete.why) && /does not parse/.test(cutOff.why) && /could not be read/.test(unreadable.why) && at3.ok === true && /backwards/.test(regress.why) && /lost 1 of 10/.test(lyingOk.why),
    J(all.map((x) => x.why)));
}
{ // 4 the controller's stop check, a stalled monitor, and a restarted monitor
  const w = world(), m = w.mon(), stop = gatewayStop(w.L, w.io, { runId: RID, maxAgeMs: MAX }); const before = stop(); await m.observe(); const ok1 = stop();
  w.t += 40_000; const stalled = stop();                                 // the monitor has stalled: nothing new for 40 s
  await m.observe(); const back = stop();
  w.bursts = [{ sent: 10, received: 8 }]; await m.observe(); const m2 = w.mon(); const carried = await m2.observe(), afterRestart = stop();
  const o = world(); o.files.set(gatewayStatus(o.L), J({ runId: OLD, seq: 9, startedAt: 1, finishedAt: 2, sent: 10, received: 10, ok: true, firstFailure: null })); const fresh = await o.mon().observe();
  const bad = world(); bad.files.set(gatewayStatus(bad.L), 'garbage'); const fromGarbage = await bad.mon().observe();
  check('4 THE STOP CHECK SAYS STOP FOR UNKNOWN AS FOR LOSS, AND A RESTART KEEPS THE FAILURE: with no status the check answers a reason; after one good burst, null. A monitor that stalls for 40 s is a stop (too old). It recovers when a burst completes. After a lossy burst a NEW monitor over the same file goes on from that seq and still carries the failure, and the check still says stop. A new monitor over another run\'s status starts at seq 1 with no failure. One over a file that is not a status starts with a failure',
    typeof before === 'string' && ok1 === null && typeof stalled === 'string' && /old/.test(stalled) && back === null && carried.seq === 4 && carried.firstFailure?.seq === 3 && typeof afterRestart === 'string' && fresh.seq === 1 && fresh.firstFailure === null && fromGarbage.firstFailure?.seq === 0 && fromGarbage.ok === true,
    J([before, ok1, stalled, back, carried, afterRestart, fresh, fromGarbage]));
}
{ // 5 stopping the monitor, and the arithmetic of the cycle
  const w = world(), m = w.mon(); await m.observe(); const no = m.stop(() => false), noFn = m.stop(), went = await m.observe(); const yes = m.stop(() => true), after = await m.observe();
  check('5 THE MONITOR IS STOPPED ONLY AFTER THE RELEASE IS SHOWN, AND THE CYCLE HAS TO FIT: asked to stop while the release is not verified, or with nothing to verify it by, the monitor goes on and observes again. Asked with a verified release it stops and observes no more. A 6 s burst bound with a 5 s sleep and a 1 s poll fits inside 30 s; a 30 s sleep does not; a 10 s burst bound with a 10 s sleep does not',
    no.stopped === false && noFn.stopped === false && went?.seq === 2 && yes.stopped === true && after === null && m.stopped() === true
      && cycleFits({ maxAgeMs: 30_000, burstMaxMs: 6000, sleepMs: 5000, readerPollMs: 1000 }) === true && cycleFits({ maxAgeMs: 30_000, burstMaxMs: 6000, sleepMs: 30_000, readerPollMs: 1000 }) === false && cycleFits({ maxAgeMs: 30_000, burstMaxMs: 10_000, sleepMs: 10_000, readerPollMs: 1000 }) === false && cycleFits({ maxAgeMs: 30_000, burstMaxMs: 6000, sleepMs: 5000 }) === false,
    J([no, noFn, went?.seq, yes, after]));
}
{ // 6 exact counts, and one seq is one observation (revision 26; Aster f757cd2f)
  const w = world(), m = w.mon(); w.bursts = [{ sent: 10, received: 11 }]; const over = await m.observe(), rOver = w.read();
  const h = world(); await h.mon().observe(); h.files.set(gatewayStatus(h.L), J({ ...h.status(), received: 11 })); const rHand = h.read();
  // the same seq read again and again is the same observation: it ages, and a new finish time on it is not a new observation
  const g = world(), mg = g.mon(), mem = { seq: null, finishedAt: null }; await mg.observe(); const first = g.read(mem), again = g.read(mem); g.t += 20_000; const aged = g.read(mem); g.t += 11_000; const stale = g.read(mem);
  g.files.set(gatewayStatus(g.L), J({ ...g.status(), finishedAt: g.t })); const refreshed = g.read(mem);
  const g2 = world(), m2 = g2.mon(), mem2 = { seq: null, finishedAt: null }; await m2.observe(); g2.read(mem2); const orig = g2.status(); g2.files.set(gatewayStatus(g2.L), J({ ...orig, startedAt: orig.startedAt + 1 })); const altered = g2.read(mem2);
  g2.files.set(gatewayStatus(g2.L), J(orig)); const restored = g2.read(mem2); await m2.observe(); const next = g2.read(mem2);
  check('6 THE COUNTS MUST BE EXACT, AND ONE SEQ IS ONE OBSERVATION: a burst that reports eleven received of ten sent is a FAILURE at the monitor, kept as the first failure, and is refused by the reader; a status edited to say eleven of ten is refused too. Read twice, the same observation is ok twice; it is still ok 20 s on and stale 31 s on. Giving that same seq a new finish time does NOT refresh it: it is refused as changed. Any other change under the same seq is refused. The unchanged original reads ok again, and the next seq is accepted',
    over.ok === false && over.firstFailure?.seq === 1 && rOver.ok === false && rHand.ok === false && /11/.test(rHand.why) && first.ok === true && again.ok === true && aged.ok === true && stale.ok === false && /old/.test(stale.why) && refreshed.ok === false && /same seq|changed/.test(refreshed.why) && altered.ok === false && /same seq|changed/.test(altered.why) && restored.ok === true && next.ok === true && next.seq === 2,
    J([over, rOver, rHand, first, again, aged, stale, refreshed, altered, restored, next]));
}
console.log(`\ntest-gateway-monitor: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
