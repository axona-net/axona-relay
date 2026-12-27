#!/usr/bin/env node
// two-roots-measure / bare-connect-run.mjs
// THE BARE RUNNER of the cold-connection capture: the same attempt with NO KERNEL. RUN BY HAND, never by the suite.
//   node bare-connect-run.mjs <relay checkout> <out.jsonl> <attempts> [windowMs] [loopback]
// With the word `loopback` both connections are bound to 127.0.0.1 (the library's bindAddress), so each end's one
// candidate is a loopback candidate and no interface of the machine carries the check.
// Each attempt is a FRESH node process: two RTCPeerConnection objects of node-datachannel's polyfill (resolved from the
// relay checkout, as cold-connect-run.mjs resolves it), iceServers [], end a makes a data channel and an offer, end b
// answers, every local candidate is handed to the other end in a microtask as it is gathered, and one that arrives
// before the remote description is queued and added after it (what the kernel's mesh does). Nothing leaves this
// machine. One JSON line per attempt goes to <out.jsonl>: the capture, the wall time, the 1-minute load, and for each
// end the candidates it gathered as TYPE/PROTOCOL/KIND OF ADDRESS (loopback, link-local, private, mdns, other), NEVER
// an address, with the final connection, ICE and gathering states and the count of remote candidates added.
import { spawn } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import { loadavg } from 'node:os';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { captureAttempt, captureSeries } from './cold-connect.mjs';

// The kind of an address, so that no address is ever written down.
export function addressKind(addr) {
  const a = String(addr || '').toLowerCase();
  if (a.endsWith('.local')) return 'mdns';
  if (a === '::1' || a.startsWith('127.')) return 'loopback';
  if (a.startsWith('169.254.') || /^fe[89ab]/.test(a)) return 'link-local';
  if (a.startsWith('10.') || a.startsWith('192.168.') || /^172\.(1[6-9]|2\d|3[01])\./.test(a) || /^f[cd]/.test(a)) return 'private';
  return a.includes(':') ? 'other-v6' : 'other-v4';
}
// "candidate:<foundation> <component> <proto> <priority> <address> <port> typ <type> ..." read as type/proto/kind.
export function candidateShape(line) {
  const p = String(line || '').replace(/^a=/, '').split(/\s+/);
  if (p.length < 8 || p[6] !== 'typ') return 'unparsed';
  return `${p[7]}/${String(p[2]).toLowerCase()}/${addressKind(p[4])}`;
}

const args = process.argv.slice(2);
if (args[0] === '--child') {
  const [, R, win, bind] = args, windowMs = Number(win), cfg = bind === 'loopback' ? { iceServers: [], bindAddress: '127.0.0.1' } : { iceServers: [] };
  const ndc = await import(createRequire(join(R, 'package.json')).resolve('node-datachannel/polyfill'));
  const P = {};
  const mk = (name, other) => {
    const pc = new ndc.RTCPeerConnection({ ...cfg });
    const e = { pc, other, dc: null, got: [], gathered: [], pending: [], added: 0, addErrors: 0, states: [] };
    pc.onicecandidate = (ev) => { const c = ev?.candidate; if (!c || !c.candidate) return; e.gathered.push(candidateShape(c.candidate)); queueMicrotask(() => { void P[other].take(c); }); };
    pc.oniceconnectionstatechange = () => { e.states.push('ice:' + pc.iceConnectionState); };
    pc.onconnectionstatechange = () => { e.states.push('pc:' + pc.connectionState); };
    e.wire = (dc) => { e.dc = dc; dc.onmessage = (m) => { try { const o = JSON.parse(String(m.data)); if (typeof o.tag === 'string') e.got.push(o.tag); } catch { /* */ } }; };
    pc.ondatachannel = (ev) => e.wire(ev.channel);
    e.add = async (c) => { try { await pc.addIceCandidate(c); e.added++; } catch { e.addErrors++; } };
    e.take = async (c) => { if (pc.remoteDescription && pc.remoteDescription.type) await e.add(c); else e.pending.push(c); };
    e.flush = async () => { while (e.pending.length) await e.add(e.pending.shift()); };
    return e;
  };
  P.a = mk('a', 'b'); P.b = mk('b', 'a');
  const dial = async () => {
    P.a.wire(P.a.pc.createDataChannel('cold'));
    const offer = await P.a.pc.createOffer(); await P.a.pc.setLocalDescription(offer);
    queueMicrotask(async () => { try {
      await P.b.pc.setRemoteDescription({ type: 'offer', sdp: offer.sdp }); await P.b.flush();
      const answer = await P.b.pc.createAnswer(); await P.b.pc.setLocalDescription(answer);
      queueMicrotask(async () => { try { await P.a.pc.setRemoteDescription({ type: 'answer', sdp: answer.sdp }); await P.a.flush(); } catch (err) { P.a.states.push('answer-threw:' + String(err?.message || err).slice(0, 60)); } });
    } catch (err) { P.b.states.push('offer-threw:' + String(err?.message || err).slice(0, 60)); } });
  };
  const end = (k) => ({ state: () => ({ connected: P[k].pc.connectionState === 'connected', open: P[k].dc?.readyState === 'open' }), send: async (tag) => { P[k].dc.send(JSON.stringify({ tag })); }, received: () => P[k].got.slice() });
  const ends = { a: { ...end('a'), dial }, b: { ...end('b') } };
  let rec; try { rec = await captureAttempt({ ends, windowMs }); } catch (e) { rec = { verdict: 'attempt-threw', why: String(e?.message || e).slice(0, 120) }; }
  const fin = (k) => ({ gathered: P[k].gathered, added: P[k].added, addErrors: P[k].addErrors, stillQueued: P[k].pending.length, pc: P[k].pc.connectionState, ice: P[k].pc.iceConnectionState, gathering: P[k].pc.iceGatheringState, states: P[k].states.slice(0, 30).join('>') });
  rec.bare = { a: fin('a'), b: fin('b') };
  process.stdout.write('\nCOLD ' + JSON.stringify(rec) + '\n');
  process.exit(0);
}
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [R, out, nArg, winArg, bindArg] = args, n = Number(nArg), windowMs = Number(winArg || 3_000), bind = bindArg === 'loopback' ? 'loopback' : 'default';
  if (!R || !out || !Number.isInteger(n) || n < 1) { console.error('usage: bare-connect-run.mjs <relay checkout> <out.jsonl> <attempts> [windowMs] [loopback]'); process.exit(2); }
  const me = fileURLToPath(import.meta.url);
  const one = (i) => new Promise((resolve) => {
    const child = spawn(process.execPath, [me, '--child', R, String(windowMs), bind], { stdio: ['ignore', 'pipe', 'ignore'] }); let buf = '', done = false;
    const killer = setTimeout(() => { if (!done) { try { child.kill('SIGKILL'); } catch { /* */ } } }, windowMs + 20_000);
    child.stdout.on('data', (d) => { buf += d; });
    child.on('close', (code) => { done = true; clearTimeout(killer); const line = buf.split('\n').filter((l) => l.startsWith('COLD ')).pop(); let rec;
      try { rec = line ? JSON.parse(line.slice(5)) : { verdict: 'child-gave-nothing', why: `the attempt's process ended (${code}) with no capture` }; } catch { rec = { verdict: 'child-gave-nothing', why: 'the capture line did not parse' }; }
      const row = { at: new Date().toISOString(), n: i, mode: bind === 'loopback' ? 'bare-loopback' : 'bare', load1: Math.round(loadavg()[0] * 100) / 100, ...rec }; appendFileSync(out, JSON.stringify(row) + '\n'); resolve(rec); });
  });
  const s = await captureSeries(one, n);
  const opens = s.attempts.filter((r) => r.verdict === 'pass').map((r) => Math.max(r.openMs.a, r.openMs.b)).sort((x, y) => x - y);
  console.log(JSON.stringify({ attempts: n, windowMs, firstVerdict: s.firstVerdict, seriesPass: s.pass, failures: s.failures, kinds: s.kinds, bothOpenMs: opens.length ? { min: opens[0], median: opens[Math.floor(opens.length / 2)], max: opens[opens.length - 1] } : null }));
}
