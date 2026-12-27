#!/usr/bin/env node
// two-roots-measure / cold-connect-run.mjs
// THE RUNNER of the cold-connection capture. RUN BY HAND, never by the suite.
//   node cold-connect-run.mjs <kernel worktree> <relay checkout> <out.jsonl> <attempts> [windowMs] [mode]
// mode is any of these words joined by +: plain, link-cut (the link cut installed, cutting nothing), one-side (only end a
// dials: b is not told of a, so no attempt is replaced), sync (a signal is handed over at once, not in a microtask),
// loopback (the runner's ICE configuration carries the library's bindAddress 127.0.0.1; the kernel is not changed).
// Each attempt is a FRESH node process: two kernel MeshManagers on real RTCPeerConnection (node-datachannel), signalled by
// direct calls, NO bridge, NO ICE server, host candidates only. Nothing leaves this machine; no relay and no bridge is
// touched. One JSON line per attempt goes to <out.jsonl>: the capture, the wall time, this machine's 1-minute load, and
// on a failure the NAMES of the mesh's log events with their times (no event contents: those can hold addresses).
import { spawn } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import { loadavg } from 'node:os';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { captureAttempt, captureSeries } from './cold-connect.mjs';

const args = process.argv.slice(2);
if (args[0] === '--child') {
  const [, K, R, win, withCut] = args, windowMs = Number(win);
  const mode = String(withCut || 'plain'), oneSide = mode.includes('one-side'), syncSignal = mode.includes('sync');
  const linkCut = mode.includes('link-cut') ? (await import('./link-cut.mjs')).installLinkCut : null;   // as the three link-cut suites set their peers up: installed, cutting nothing
  const ndc = await import(createRequire(join(R, 'package.json')).resolve('node-datachannel/polyfill'));
  globalThis.RTCPeerConnection = ndc.RTCPeerConnection; globalThis.RTCSessionDescription = ndc.RTCSessionDescription; globalThis.RTCIceCandidate = ndc.RTCIceCandidate;
  const { MeshManager } = await import(pathToFileURL(join(K, 'src/transport/web/mesh.js')).href);
  const P = {}, t0 = performance.now();
  const mk = (name, other) => { const events = [], got = [];
    const m = new MeshManager({ sendSignal: (to, payload) => { const hand = () => { try { P[to]?.mesh.onSignal(name, payload); } catch { /* */ } }; if (syncSignal) hand(); else queueMicrotask(hand); return true; }, log: (ev) => events.push([Math.round(performance.now() - t0), ev]) });
    m._iceConfig = () => (mode.includes('loopback') ? { iceServers: [], bindAddress: '127.0.0.1' } : { iceServers: [] }); m.setMyId(name); if (linkCut) linkCut(m); m.onMessage((from, payload) => { if (payload && typeof payload.tag === 'string') got.push(payload.tag); });
    return { mesh: m, events, got, other }; };
  P.a = mk('a', 'b'); P.b = mk('b', 'a');
  const end = (k) => ({ state: () => ({ connected: P[k].mesh._peers?.get(P[k].other)?.pc?.connectionState === 'connected', open: P[k].mesh.isConnected(P[k].other) }), send: async (tag) => { P[k].mesh.send(P[k].other, { type: 'cold-probe', tag }); }, received: () => P[k].got.slice() });
  const ends = { a: { ...end('a'), dial: async () => { P.a.mesh.onPeerList(['b']); } }, b: { ...end('b'), dial: async () => { if (!oneSide) P.b.mesh.onPeerJoined('a'); } } };
  let rec; try { rec = await captureAttempt({ ends, windowMs }); } catch (e) { rec = { verdict: 'attempt-threw', why: String(e?.message || e).slice(0, 120) }; }
  if (rec.verdict !== 'pass') rec.events = { a: P.a.events.slice(0, 60), b: P.b.events.slice(0, 60) };
  rec.names = { a: P.a.events.slice(0, 40).map((e) => e[1]).join('>'), b: P.b.events.slice(0, 40).map((e) => e[1]).join('>') };   // the order of event names, always
  process.stdout.write('\nCOLD ' + JSON.stringify(rec) + '\n');
  process.exit(0);
}
const [K, R, out, nArg, winArg, mode] = args, n = Number(nArg), windowMs = Number(winArg || 10_000);
if (!K || !R || !out || !Number.isInteger(n) || n < 1) { console.error('usage: cold-connect-run.mjs <kernel worktree> <relay checkout> <out.jsonl> <attempts> [windowMs]'); process.exit(2); }
const me = fileURLToPath(import.meta.url);
const one = (i) => new Promise((resolve) => {
  const child = spawn(process.execPath, [me, '--child', K, R, String(windowMs), mode || 'plain'], { stdio: ['ignore', 'pipe', 'ignore'] }); let buf = '', done = false;
  const killer = setTimeout(() => { if (!done) { try { child.kill('SIGKILL'); } catch { /* */ } } }, windowMs + 20_000);
  child.stdout.on('data', (d) => { buf += d; });
  child.on('close', (code) => { done = true; clearTimeout(killer); const line = buf.split('\n').filter((l) => l.startsWith('COLD ')).pop(); let rec;
    try { rec = line ? JSON.parse(line.slice(5)) : { verdict: 'child-gave-nothing', why: `the attempt's process ended (${code}) with no capture` }; } catch { rec = { verdict: 'child-gave-nothing', why: 'the capture line did not parse' }; }
    const row = { at: new Date().toISOString(), n: i, mode: mode || 'plain', load1: Math.round(loadavg()[0] * 100) / 100, ...rec }; appendFileSync(out, JSON.stringify(row) + '\n'); resolve(rec); });
});
const s = await captureSeries(one, n);
const opens = s.attempts.filter((r) => r.verdict === 'pass').map((r) => Math.max(r.openMs.a, r.openMs.b)).sort((x, y) => x - y);
console.log(JSON.stringify({ attempts: n, windowMs, firstVerdict: s.firstVerdict, seriesPass: s.pass, failures: s.failures, kinds: s.kinds, failedAttempts: s.attempts.filter((r) => r.verdict !== 'pass').map((r) => r.n), bothOpenMs: opens.length ? { min: opens[0], median: opens[Math.floor(opens.length / 2)], max: opens[opens.length - 1] } : null }));
