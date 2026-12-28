// two-roots-measure / test-controller-r16.mjs
// R33 (revision 24; Aster 830bcfcd). The release latch is asked before EACH publish and each seat, not once before the
// writer's whole call. The REAL write drivers (write-drivers.mjs) run inside the controller's fake world. RED against b305602.
import { world, PRE } from './test-world.mjs';
import { runSheet, runOne, RUN0, SHEET0, baselineDigest } from './controller.mjs';
import { makeWriters } from './write-drivers.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const mid = (s, n) => (s === 'A' ? 'a' : 'b') + String(n).padStart(3, '0') + 'e'.repeat(60);
// the real writers over two fake sides; `when(x)` answers the latch; `onPublish(x, side, n)` runs inside each publish
const real = async ({ when = () => false, onPublish = null, run = {} } = {}) => { const x = world({}); x.pubs = []; x.seats = [];
  const side = (s) => ({ publish: async (body) => { x.pubs.push(`${s}${body.n}`); x.w.wrote = true; if (onPublish) await onPublish(x, s, body.n); return { msgId: mid(s, body.n), confirmed: true }; }, seat: async () => { x.seats.push(s); return true; } });
  const wr = makeWriters({ sides: { A: side('A'), B: side('B') } }), fakeWrite = x.d.writeEachSide;
  x.d.writeEachSide = async (r, tok) => { const out = await wr.writeEachSide({ ...r, runId: PRE.runId }, tok); if (!out.stoppedEarly) await fakeWrite(r, tok); return out; };
  x.d.released = async () => { x.w.log.push('released?'); return when(x); };
  const out = await runSheet({ runs: [{ ...RUN0, ...run }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0], x, log: x.w.log }; };
console.log('test-controller-r16: the latch before each publish');

{
  const never = await real();
  const atA1 = await real({ when: (x) => x.pubs.length >= 1 });                       // released as soon as A1 has been published
  check('A [A] A RELEASE DURING THE FIRST WRITE STOPS THE SECOND: with a latch that never reads released, run 0 publishes A1 then B1. With a latch that reads released once A1 is out, B1 is NOT published: one publish, the run ends as watchdog-released, the cut and the frame control are released by the clean-up, and the clean-up is clean',
    J(never.x.pubs) === J(['A1', 'B1']) && J(atA1.x.pubs) === J(['A1']) && atA1.r.outcome === 'watchdog-released' && atA1.log.includes('linkRelease') && atA1.log.includes('clearControl') && atA1.r.cleanup?.ok === true && atA1.out.clearance.ok === false,
    J([never.x.pubs, atA1.x.pubs, atA1.r.outcome, atA1.r.cleanup?.ok ?? null]));
}
{
  // the release lands WHILE A1 is in flight: A1 was already started and is not undone; it is reported as in flight when the release was seen
  let flip = false; const during = await real({ when: () => flip, onPublish: async (x, s, n) => { if (s === 'A' && n === 1) flip = true; } });
  const unread = await real({ when: (x) => { if (x.pubs.length >= 1) throw new Error('EIO'); return false; } });
  // unreadable ONCE, at the question before B1, and "not released" at every question after: the run is closed all the same
  let asked = 0; const once = await real({ when: (x) => { if (x.pubs.length === 1 && asked++ === 0) throw new Error('EIO'); return false; } });
  check('B [A] WORK ALREADY IN FLIGHT IS TOLD APART, AND AN UNREADABLE LATCH STOPS THE NEXT WRITE TOO: a release that lands while A1 is being published does not undo A1 and does stop B1; the report says one write had been started before the release was seen and none after. A latch that cannot be read once A1 is out stops B1 the same way, as "could not be read"; and one that fails to read ONCE, before B1, and reads clear ever after still closes the run there: no reader joins',
    J(during.x.pubs) === J(['A1']) && during.r.outcome === 'watchdog-released' && during.r.writesBeforeRelease === 1 && during.r.writesAfterRelease === 0 && J(unread.x.pubs) === J(['A1']) && unread.r.outcome === 'watchdog-released' && /could not be read/.test(String(unread.r.watchdog)) && J(once.x.pubs) === J(['A1']) && once.r.outcome === 'watchdog-released' && !once.log.includes('reconcile'),
    J([during.x.pubs, during.r.outcome, during.r.writesBeforeRelease ?? null, during.r.writesAfterRelease ?? null, unread.x.pubs, unread.r.watchdog ?? null, once.x.pubs, once.r.outcome]));
}
{
  // revision 26 (Aster 53476343): the latch answer arrives AFTER the clean-up has begun. Real time: the call bound is 100 ms.
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const race = async (kind) => { const x = world({}); x.pubs = []; x.seats = []; let slow = false;
    const side = (s) => ({ publish: async (body) => { x.pubs.push(`${s}${body.n}`); x.w.wrote = true; if (s === 'A') { await wait(75); slow = true; } return { msgId: mid(s, body.n), confirmed: true }; }, seat: async () => { x.seats.push(s); if (s === 'A') { await wait(75); slow = true; } return true; } });
    const wr = makeWriters({ sides: { A: side('A'), B: side('B') } });
    x.d.writeEachSide = (r, tok) => wr.writeEachSide({ ...r, runId: PRE.runId }, tok); x.d.seatEachSide = (r, tok) => wr.seatEachSide(r, tok);
    x.d.released = async () => { if (slow) { slow = false; await wait(75); } return false; };          // the question asked after A's operation takes 75 ms and answers "not released"
    const rep = await runOne({ ...RUN0, callMs: 100, ...(kind === 'seat' ? { empty: true, expectedMessages: undefined, preload: undefined, writesPerSide: undefined } : {}) }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, hard: true, roster: PRE.roster, runId: PRE.runId });
    await wait(200); return { rep, x }; };
  const pub = await race('publish'), seat = await race('seat');
  check('C [A] A LATCH ANSWER THAT COMES BACK AFTER THE CLEAN-UP BEGAN STARTS NOTHING: A1 takes 75 ms; the question before B1 takes another 75 ms and answers "not released"; the driver\'s call is abandoned at its 100 ms bound in between and the clean-up begins. A1 is allowed to finish. B1 is NEVER started, though the latch said clear. The run is a deadline and the clean-up is clean. The same for the two seats of an empty run',
    J(pub.x.pubs) === J(['A1']) && pub.rep.outcome === 'deadline' && pub.rep.cleanup?.ok === true && J(seat.x.seats) === J(['A']) && seat.rep.outcome === 'deadline' && seat.rep.cleanup?.ok === true,
    J([pub.x.pubs, pub.rep.outcome, pub.rep.cleanup?.ok ?? null, seat.x.seats, seat.rep.outcome, seat.rep.cleanup?.ok ?? null, seat.rep.error ?? null]));
}
{
  // the token itself, asked by a driver that is still running after its call was abandoned: each of its three answers apart
  const wait = (ms) => new Promise((r) => setTimeout(r, ms)); const x = world({}); const seen = {};
  x.d.released = async () => false;
  x.d.writeEachSide = async (r, tok) => { await wait(180); seen.live = tok.live(); seen.check = await tok.check(); seen.began = tok.began(); return { keys: [], bySide: { A: [], B: [] }, stoppedEarly: true }; };
  const rep = await runOne({ ...RUN0, callMs: 100 }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, hard: true, roster: PRE.roster, runId: PRE.runId }); await wait(300);
  // and the check that was ASKED while the run was live and ANSWERED after the clean-up began: asked 50 ms in, the latch takes 75 ms, the call is abandoned at 100 ms
  const y = world({}); const mid2 = {}; let slowLatch = false;
  y.d.released = async () => { if (slowLatch) await wait(75); return false; };
  y.d.writeEachSide = async (r, tok) => { await wait(50); slowLatch = true; mid2.liveWhenAsked = tok.live(); mid2.check = await tok.check(); mid2.liveAfter = tok.live(); return { keys: [], bySide: { A: [], B: [] }, stoppedEarly: true }; };
  const rep2 = await runOne({ ...RUN0, callMs: 100 }, y.d, { now: y.now, mono: y.now, sleep: y.sleep, hard: true, roster: PRE.roster, runId: PRE.runId }); await wait(300);
  check('D [A] ONCE THE CLEAN-UP HAS BEGUN THE TOKEN SAYS NO THREE WAYS: a driver that outlives its abandoned call and then asks finds the token not live, the check false though the latch itself reads clear, and began() refusing, with no operation counted. A check ASKED while the run was live and ANSWERED "clear" after the clean-up began is false too',
    rep.outcome === 'deadline' && seen.live === false && seen.check === false && seen.began === false && (rep.writesBeforeRelease ?? 0) === 0 && rep2.outcome === 'deadline' && mid2.liveWhenAsked === true && mid2.check === false && mid2.liveAfter === false, J([rep.outcome, seen, rep2.outcome, mid2]));
}
console.log(`\ntest-controller-r16: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
