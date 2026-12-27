// =====================================================================
// fault-switch.mjs — TEST-ONLY, user-space impairment of routed frames
// between named relays (Two-Roots testnet measurement plan v0.3, option a;
// David 2026-12-23: build and validate locally).
//
// WHAT IT IS. A wrapper round AxonaManager.prototype._route, and that one
// function only: the kernel's _send picks a target and hands its frame to
// _route, so every frame of a hand-over leaves a relay through _route once.
// Only frames that carry a round id are touched: an ordinary pull-up or
// subscribe of the same type is not. With `topics` set, only those topics.
// For a hand-over frame whose TARGET is a named peer and whose TYPE is
// listed, the switch makes ONE decision per emission: it may DROP
// it, DELAY it (queued per target, order kept), or do neither. It shapes
// FRAMES. It is not packet loss: nothing below it retransmits a dropped frame.
//
// WHAT IT IS NOT. Not in the kernel. Not on any production relay. It does
// nothing at all unless TWO_ROOTS_FAULT_CONTROL names a readable control file
// whose `enabled` is true.
//
// CONTROL FILE (JSON, re-read when its mtime changes: on every frame, at the
// moment a delayed frame is due, and every 250 ms). Optional "topics": a list of
// topic id prefixes (12 hex, as the relay logs them) that limits the switch to them.
// Optional "sync": true, the PAIRED CONTROL: also shape the ordinary sync pull and its
// answer (which carry no round id) for the named topics. Off by default; ignored without
// "topics". Such rows carry sync:true and an empty round id.
// Optional "syncTrace": true records those same ordinary pulls and answers (pass rows, why
// sync-trace) and never drops or delays them. Ignored without "topics", and when "sync" is on.
// Optional "replicate": true SHAPES replication frames on the named topics (rows marked replicate:true);
// without it, "syncTrace" records them and never shapes them.
// Optional "fromPeers": sender ids; with it only frames FROM those senders TO "peers" are touched.
// Every row carries `from` (10 hex of the sender) and `to`. A row is a ROUTE ATTEMPT at the sender:
// it does not show that the frame arrived.
// LOG ROWS: pass, drop, delay (queued), release (sent, with the actual wait),
// discard (queued, then the control went away).
//   { "enabled": true, "seed": 1,
//     "peers": ["<66-hex node id>", ...],        // frames TO these are eligible
//     "types": ["pubsub:pullup", ...] | null,    // null = every hand-over type
//     "dropPct": 0..100,                         // seeded, per eligible frame
//     "delayMs": 0,                              // queued delay, order kept per target
//     "burst": { "deadMs": 3000, "periodMs": 10000, "t0": <epoch ms> } | null,
//     "cutFrom": <epoch ms> | null, "cutTo": <epoch ms> | null }   // everything eligible dropped in [cutFrom, cutTo)
// Removing the file, or enabled:false, DISABLES it: queued delayed frames are
// discarded (and counted), and every later frame passes untouched.
//
// LOG (JSONL, TWO_ROOTS_FAULT_LOG): one DECISION row per eligible frame, and one OUTCOME row when its send settles
// ({ at, action: "outcome", eid, relay, runId, result }). rows() returns the decisions; allRows() and the file carry both:
//   { at, action: "pass"|"drop"|"delay"|"discard", why, type, to, corr, delayMs, n }
// `to` is the first 10 hex of the target and `corr` the first 8 of the round id.
// `corrFull` (hand-over frames only) is the WHOLE round id as the frame carried it, before it is cut: the one place a
// run can learn which 32-hex round an 8-hex id stands for (Aster f14ff35a; placed here on Orion 91f694db, test-only,
// the kernel untouched).
//
// WHAT WAS READ. "Nothing is shaped" is the fail-safe, and is not a statement that a control was read. At every change
// of the control file the switch reports, through `onControl`, what it found:
//   { ackAt, control: { read: 'missing' | 'invalid' | 'valid', enabled, mtime, runId, path, digest } }
// 'valid' needs a JSON object with a boolean `enabled`. `digest` is the sha256 of the file's text.
// =====================================================================
import { readFileSync, statSync, appendFileSync } from 'node:fs';
import { createHash } from 'node:crypto';

export const HANDOVER_TYPES = ['pubsub:mergeoffer', 'pubsub:pullup', 'pubsub:replayup', 'pubsub:replayack', 'pubsub:mergeclosed', 'pubsub:sub'];

const lc = (h) => String(h).toLowerCase();
const hexOf = (big) => (typeof big === 'bigint' ? big.toString(16).padStart(66, '0') : lc(big));
function mulberry32(a) { return () => { a |= 0; a = (a + 0x6D2B79F5) | 0; let t = Math.imul(a ^ (a >>> 15), 1 | a); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }

export function createFaultSwitch({ controlPath = process.env.TWO_ROOTS_FAULT_CONTROL || null, logPath = process.env.TWO_ROOTS_FAULT_LOG || null, now = () => Date.now(), pollMs = 250, onControl = null, runId = process.env.TWO_ROOTS_RUN_ID || null, slot = process.env.TWO_ROOTS_SLOT || null } = {}) {
  const st = { eid: 0, control: null, reported: false, ctl: null, mtime: -1, rand: null, seed: null, n: 0, queues: new Map(), gen: 0, counts: { pass: 0, drop: 0, delay: 0, discard: 0, release: 0, outcome: 0 }, rows: [], timer: null, installed: [] };
  const log = (row) => {
    st.counts[row.action]++; row.n = ++st.n; st.rows.push(row);
    if (st.rows.length > 5000) st.rows.shift();
    if (logPath) { try { appendFileSync(logPath, JSON.stringify(row) + '\n'); } catch { /* the log is evidence only */ } }
  };
  const disable = (why) => {
    if (st.ctl) st.gen++;                                    // every queued delayed frame belongs to a dead generation
    st.ctl = null; st.mtime = -1;
    for (const q of st.queues.values()) for (const f of q.pending) if (!f.done) { f.done = true; log({ at: now(), action: 'discard', why, eid: f.eid, runId, relay: slot, type: f.type, from: f.from, to: f.to, corr: f.corr, topic: f.topic, delayMs: null }); f.resolve({ consumed: false, faultDiscarded: true }); }
    st.queues.clear();
  };
  // what was read, said once per change of the file (and once at the first look)
  const report = (c) => { st.control = { path: controlPath, enabled: null, mtime: -1, runId: null, digest: null, ...c }; st.ackAt = now(); st.reported = true; if (onControl) { try { onControl({ ackAt: st.ackAt, control: st.control }); } catch { /* evidence only */ } } };
  const refresh = () => {
    if (!controlPath) { if (st.ctl) disable('no-control-path'); return; }
    let m; try { m = statSync(controlPath).mtimeMs; } catch { const changed = st.ctl || st.mtime !== -1 || !st.reported; if (st.ctl || st.mtime !== -1) disable('control-removed'); st.mtime = -1; if (changed) report({ read: 'missing' }); return; }
    if (m === st.mtime) return;
    let c, text = null; try { text = readFileSync(controlPath, 'utf8'); c = JSON.parse(text); } catch { disable('control-unreadable'); st.mtime = m; report({ read: 'invalid', mtime: m, digest: text === null ? null : createHash('sha256').update(text).digest('hex') }); return; }
    st.mtime = m;
    const digest = createHash('sha256').update(text).digest('hex');
    if (!c || typeof c !== 'object' || Array.isArray(c) || typeof c.enabled !== 'boolean') { disable('disabled'); report({ read: 'invalid', mtime: m, digest }); return; }
    const said = { read: 'valid', enabled: c.enabled, mtime: m, digest, runId: typeof c.runId === 'string' ? c.runId : null };
    if (c.enabled !== true) { disable('disabled'); report(said); return; }
    if (!st.ctl) st.gen++;
    st.ctl = { peers: new Set((c.peers || []).map(lc)), fromPeers: Array.isArray(c.fromPeers) && c.fromPeers.length ? new Set(c.fromPeers.map(lc)) : null, types: Array.isArray(c.types) ? new Set(c.types) : new Set(HANDOVER_TYPES), topics: Array.isArray(c.topics) && c.topics.length ? c.topics.map(lc) : null, sync: c.sync === true, syncTrace: c.syncTrace === true, replicate: c.replicate === true, dropPct: Math.max(0, Math.min(100, Number(c.dropPct) || 0)), delayMs: Math.max(0, Number(c.delayMs) || 0),
      burst: c.burst && c.burst.periodMs > 0 ? { deadMs: +c.burst.deadMs || 0, periodMs: +c.burst.periodMs, t0: +c.burst.t0 || 0 } : null, cutFrom: Number.isFinite(c.cutFrom) ? c.cutFrom : null, cutTo: Number.isFinite(c.cutTo) ? c.cutTo : null };
    if (st.seed !== c.seed) { st.seed = c.seed; st.rand = mulberry32((Number(c.seed) | 0) || 1); }
    report(said);
  };
  /** Decide and act for ONE emission. `send` performs the real send and returns its promise. */
  const handle = (targetHex, type, payload, send, fromHex = null) => {
    refresh();
    const c = st.ctl;
    if (!c || !c.peers.has(targetHex)) return send();
    // `peers` names TARGETS. `fromPeers`, when given, also names SENDERS, so one ordered pair can be shaped
    // and no other. A row always carries the sender it was routed by.
    if (c.fromPeers && !(fromHex && c.fromPeers.has(fromHex))) return send();
    const fromShort = fromHex ? fromHex.slice(0, 10) : null;
    // REPLICATION is not a hand-over frame and is not in the type list. A root that receives a replica for a
    // topic it roots keeps its claim and unions the bodies in (the kernel's UNION_AT_ROOT policy), so between
    // two roots it moves custody with no round. It is RECORDED under syncTrace, and SHAPED only under its own
    // opt-in `replicate: true`; both need `topics`.
    if (type === 'pubsub:replicate') {
      const tHex = lc(payload?.topicId ?? '');
      if (!c.topics || !c.topics.some((pre) => tHex.startsWith(pre))) return send();
      if (!c.replicate) {
        if (c.syncTrace) log({ at: now(), runId, relay: slot, trace: true, type, from: fromShort, to: targetHex.slice(0, 10), corr: '', topic: tHex.slice(0, 12), sync: true, replicate: true, action: 'pass', why: 'sync-trace', delayMs: 0, msgs: Array.isArray(payload?.msgs) ? payload.msgs.length : null, sinceHw: null });
        return send();
      }
    } else if (!c.types.has(type)) return send();
    // ONLY HAND-OVER FRAMES. Every frame of a round carries the round's id: `corr`,
    // or `merge.corr` on the completion subscribe. An ordinary pull-up, replay or
    // subscribe of the same type carries none and is never touched or counted.
    const corr = payload?.corr ?? payload?.merge?.corr ?? null;
    const isRound = typeof corr === 'string' && !!corr;
    // THE PAIRED CONTROL, off unless a run asks for it: `sync: true` also shapes the ORDINARY sync pull
    // and its answer (no round id), and only when `topics` names the topics. Without `topics` it stays off.
    const isRepl = type === 'pubsub:replicate';
    const isSync = !isRound && !isRepl && (type === 'pubsub:pullup' || type === 'pubsub:replayup');
    // THE TRACE, also off unless asked: `syncTrace: true` RECORDS each ordinary sync pull and answer for the
    // named topics (a pass row, why sync-trace, with how many messages the answer carries) and never drops
    // or delays one. It is how a run shows custody moving beside the round.
    if (isSync && c.topics && c.syncTrace && !c.sync) {
      const tHex = lc(payload?.topicId ?? '');
      if (c.topics.some((pre) => tHex.startsWith(pre))) log({ at: now(), runId, relay: slot, trace: true, type, from: fromShort, to: targetHex.slice(0, 10), corr: '', topic: tHex.slice(0, 12), sync: true, action: 'pass', why: 'sync-trace', delayMs: 0, msgs: Array.isArray(payload?.msgs) ? payload.msgs.length : null, sinceHw: Number.isFinite(payload?.sinceHw) ? payload.sinceHw : null });
      return send();
    }
    if (!isRound && !isRepl && !(c.sync && c.topics && isSync)) return send();
    // SCOPE: when the control names topics, only those topics' rounds.
    if (c.topics) { const tHex = lc(payload?.topicId ?? ''); if (!c.topics.some((pre) => tHex.startsWith(pre))) return send(); }
    const t = now();
    // EVERY DECISION HAS AN EMISSION ID (Aster f05419f2), carried through the queue onto its release or discard and onto its
    // OUTCOME: the row written when the real send settles. A pass or a release is a decision to hand the frame to the route. Only
    // the outcome row says what the route answered: consumed, not-consumed, transport-error, no-verdict, rejected, threw.
    const eid = ++st.eid;
    const settle = (p) => { const ids = { eid, runId, relay: slot, type, topic: lc(payload?.topicId ?? '').slice(0, 12) }; const out = (result, extra = {}) => log({ at: now(), action: 'outcome', result, ...ids, ...extra });
      let q; try { q = send(); } catch (e) { out('threw', { error: String(e?.message || e).slice(0, 80) }); throw e; }
      return Promise.resolve(q).then((v) => { out(v === undefined || v === null ? 'no-verdict' : v.consumed === false ? (v.transportError ? 'transport-error' : 'not-consumed') : (v.consumed === true ? 'consumed' : 'no-verdict')); return v; }, (e) => { out('rejected', { error: String(e?.message || e).slice(0, 80) }); throw e; }); };
    const base = { at: t, eid, runId, relay: slot, type, from: fromShort, to: targetHex.slice(0, 10), corr: isRound && !isRepl ? corr.slice(0, 8) : '', ...(isRound && !isRepl ? { corrFull: corr } : {}), topic: lc(payload?.topicId ?? '').slice(0, 12), ...(isRepl ? { sync: true, replicate: true } : (isRound ? {} : { sync: true })) };
    if (c.cutFrom !== null && t >= c.cutFrom && (c.cutTo === null || t < c.cutTo)) { log({ ...base, action: 'drop', why: 'cut', delayMs: null }); return Promise.resolve({ consumed: false, faultDropped: true }); }
    if (c.burst && ((((t - c.burst.t0) % c.burst.periodMs) + c.burst.periodMs) % c.burst.periodMs) < c.burst.deadMs) { log({ ...base, action: 'drop', why: 'burst', delayMs: null }); return Promise.resolve({ consumed: false, faultDropped: true }); }
    if (c.dropPct > 0 && st.rand() * 100 < c.dropPct) { log({ ...base, action: 'drop', why: 'loss', delayMs: null }); return Promise.resolve({ consumed: false, faultDropped: true }); }
    const q0 = st.queues.get(targetHex);
    if (c.delayMs > 0 || (q0 && q0.pending.size > 0)) {
      // QUEUED, order kept: a frame is sent no earlier than its own arrival +
      // delayMs and never before the frame queued ahead of it. A frame that
      // arrives with NO delay while others still wait joins the queue behind
      // them, so lowering the delay mid-run cannot reorder a round.
      const q = q0 || { tail: Promise.resolve(), pending: new Set() };
      st.queues.set(targetHex, q);
      const gen = st.gen, due = t + c.delayMs;
      let resolve; const out = new Promise((res) => { resolve = res; });
      const f = { eid, type, from: base.from, to: base.to, corr: base.corr, topic: base.topic, resolve, done: false };
      q.pending.add(f);
      log({ ...base, action: 'delay', why: c.delayMs > 0 ? 'delay' : 'behind-queue', delayMs: c.delayMs });
      q.tail = q.tail.then(() => new Promise((res) => { const h = setTimeout(res, Math.max(0, due - now())); h.unref?.(); })).then(() => {
        // The control is READ AGAIN at the moment of sending, not on the poll: a
        // frame whose control file was removed a few milliseconds ago is discarded.
        if (!f.done) refresh();
        q.pending.delete(f);
        if (f.done || gen !== st.gen) return;                 // discarded by a disable (which logged it)
        f.done = true;
        log({ at: now(), action: 'release', why: 'due', eid, runId, relay: slot, type, from: base.from, to: base.to, corr: base.corr, ...(base.corrFull ? { corrFull: base.corrFull } : {}), topic: base.topic, delayMs: now() - t });   // the ACTUAL wait
        return Promise.resolve().then(settle).then(resolve, (e) => resolve({ consumed: false, error: String(e?.message || e) }));
      });
      return out;
    }
    log({ ...base, action: 'pass', why: 'eligible', delayMs: 0 });
    return settle();
  };
  /** Wrap a manager CLASS. Idempotent per class. Returns an uninstall function. */
  const install = (ManagerClass) => {
    const P = ManagerClass.prototype;
    if (P.__twoRootsFaultSwitch) return () => {};
    // ONLY _route IS WRAPPED. The kernel's _send picks its target (the first
    // waypoint, or the topic id) and hands the frame to _route; wrapping both
    // decided one emission twice, and under a delay the outer copy waited in
    // the queue behind itself and the frame never left (Aster 5adcfa25).
    const route = P._route;
    P._route = function (targetBig, type, payload) { let me = null; try { me = hexOf(this.nodeId); } catch { me = null; } return handle(hexOf(targetBig), type, payload, () => route.call(this, targetBig, type, payload), me); };
    P.__twoRootsFaultSwitch = true;
    const un = () => { P._route = route; delete P.__twoRootsFaultSwitch; };
    st.installed.push(un);
    return un;
  };
  const start = () => { if (!st.timer) { st.timer = setInterval(refresh, pollMs); st.timer.unref?.(); } };
  const stop = () => { if (st.timer) clearInterval(st.timer); st.timer = null; disable('stopped'); for (const un of st.installed.splice(0)) un(); };
  return { install, refresh, start, stop, state: st, counts: () => ({ ...st.counts }), rows: () => st.rows.filter((r) => r.action !== 'outcome'), allRows: () => st.rows.slice(), status: () => ({ ackAt: st.ackAt ?? null, control: st.control }) };
}

/**
 * THE OBSERVATION LOG. The relay's own log stamps whole seconds. This writes
 * one JSONL row per hand-over and root event with the time THIS PROCESS SAW the
 * kernel log it, in ms: { obsAt, ev, ctx }. `obsAt` is an OBSERVATION time, taken
 * when the kernel called its logger, on this process's clock. It is not a time
 * the kernel recorded, and two relays' rows are comparable only as far as one
 * machine's clock is (the six testnet relays share this Mac's).
 * It wraps AxonaManager.prototype._log and changes nothing the kernel does:
 * the original is always called, and a failure to write is swallowed.
 */
export const OBSERVED = /^(merge-|root-transition$|root-verify-demote$|split-union-pull$)/;
// Each row names its RUN and its relay's SLOT when the process was started with them: a row left in the file by an earlier
// run is then told apart by what it says of itself, and a reader never has to lend a row an identity.
export function installObservationLog(ManagerClass, { path, now = () => Date.now(), sink = null, runId = process.env.TWO_ROOTS_RUN_ID || null, slot = process.env.TWO_ROOTS_SLOT || null } = {}) {
  const P = ManagerClass.prototype;
  if (P.__twoRootsObsLog || typeof P._log !== 'function') return () => {};
  const orig = P._log;
  P._log = function (level, event, ctx) {
    if (OBSERVED.test(String(event))) {
      const row = { obsAt: now(), ev: String(event), ctx, ...(runId ? { runId } : {}), ...(slot ? { relay: slot } : {}) };
      try { if (sink) sink(row); if (path) appendFileSync(path, JSON.stringify(row) + '\n'); } catch { /* evidence only */ }
    }
    return orig.call(this, level, event, ctx);
  };
  P.__twoRootsObsLog = true;
  return () => { P._log = orig; delete P.__twoRootsObsLog; };
}

// PRELOAD USE:  node --import /abs/path/fault-switch.mjs src/index.js
// Only when TWO_ROOTS_FAULT_CONTROL is set and TWO_ROOTS_FAULT_PRELOAD=1.
//
// WHICH MODULE. A relay does not import the kernel as a package: it VENDORS
// it, and reaches AxonaManager through <relay>/vendor/axona-protocol/src/...
// An ES module is one instance per URL, so the class wrapped here is the
// class the relay uses only if this preload imports that SAME file. It tries
// the vendored path under the working directory first, then the package.
//
// IT NEVER STOPS A RELAY FROM STARTING, AND NEVER FAILS IN SILENCE. Whatever
// happens is written to TWO_ROOTS_FAULT_STATUS (JSON: installed, module, why)
// and to stderr. A controller reads that file before it scores anything: a
// switch that did not attach measures nothing.
if (process.env.TWO_ROOTS_FAULT_CONTROL && process.env.TWO_ROOTS_FAULT_PRELOAD === '1') {
  const { writeFileSync, existsSync } = await import('node:fs');
  const { pathToFileURL } = await import('node:url');
  const { join } = await import('node:path');
  const { execFileSync } = await import('node:child_process');
  const ident = (() => { let startedAt = null; try { startedAt = execFileSync('ps', ['-o', 'lstart=', '-p', String(process.pid)], { encoding: 'utf8' }).trim() || null; } catch { startedAt = null; } return { slot: process.env.TWO_ROOTS_SLOT || null, runId: process.env.TWO_ROOTS_RUN_ID || null, build: process.env.TWO_ROOTS_BUILD || null, startedAt }; })();   // R7: which slot, run, build and process wrote this
  const status = (o) => { const row = { at: Date.now(), pid: process.pid, ...ident, ...o }; if (process.env.TWO_ROOTS_FAULT_STATUS) { try { writeFileSync(process.env.TWO_ROOTS_FAULT_STATUS, JSON.stringify(row)); } catch { /* evidence only */ } } console.error('[two-roots fault-switch] ' + JSON.stringify(row)); };
  try {
    const candidates = [join(process.cwd(), 'vendor/axona-protocol/src/pubsub/AxonaManager.js'), join(process.cwd(), 'node_modules/@axona/protocol/src/pubsub/AxonaManager.js')];
    const file = candidates.find((f) => existsSync(f));
    if (!file) status({ installed: false, why: 'no AxonaManager module under the working directory', tried: candidates.map((f) => f.replace(process.cwd(), '.')) });
    else {
      const url = pathToFileURL(file).href;
      const mod = await import(url);
      if (typeof mod.AxonaManager?.prototype?._route !== 'function') status({ installed: false, why: 'AxonaManager has no _route or _send to wrap', module: file.replace(process.cwd(), '.') });
      else {
        let installedRow = null;
        // every control read rewrites the status: what was read, and when
        const sw = createFaultSwitch({ onControl: (a) => { if (installedRow) status({ ...installedRow, controlAck: true, ...a }); } });
        sw.install(mod.AxonaManager);
        globalThis.__twoRootsFaultSwitch = sw;
        const obs = process.env.TWO_ROOTS_OBS_LOG ? (installObservationLog(mod.AxonaManager, { path: process.env.TWO_ROOTS_OBS_LOG }), typeof mod.AxonaManager.prototype.__twoRootsObsLog !== 'undefined') : false;
        installedRow = { installed: true, module: file.replace(process.cwd(), '.'), controlPath: process.env.TWO_ROOTS_FAULT_CONTROL, observationLog: obs };
        status({ ...installedRow, controlAck: false });
        sw.start(); sw.refresh();
      }
    }
  } catch (e) { status({ installed: false, why: 'preload error: ' + String(e?.message || e) }); }
}
