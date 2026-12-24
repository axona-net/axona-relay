#!/usr/bin/env node
// A DIAGNOSTIC, NOT A GATE. Its exit code says only that the diagnostic ran and its
// observations were as recorded. It prints an ISOLATION VERDICT, and that verdict is
// what a launcher must read: `requireIsolation()` below throws unless the verdict is
// exactly 'isolated'. On this profile the verdict is 'not-isolated'.
//
// CONFINEMENT FIXTURES for the local rehearsal: is a child process started under a
// macOS sandbox profile able to reach LOOPBACK and unable to reach anything else?
// Disposable local processes only. The "non-loopback" endpoint is an address of THIS
// Mac on its own network interface: nothing outside this machine is contacted, and no
// address is printed. Run: node ops/two-roots-measure/test-confinement.mjs
import net from 'node:net';
import dgram from 'node:dgram';
import os from 'node:os';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

export const LOOPBACK_ONLY_PROFILE = [
  '(version 1)',
  '(allow default)',
  '(deny network*)',                                        // every socket operation, then back only what loopback needs
  '(allow network-outbound (remote ip "localhost:*"))',     // connect and send: to loopback only
  '(allow network-inbound (local ip "localhost:*"))',       // accept and receive: on loopback only
  '(allow network-bind (local ip "localhost:*"))',          // bind: loopback only
].join('\n');

/** A launcher calls this with the verdict. Anything but exactly 'isolated' is refused: failure and unknown alike. */
export function requireIsolation(verdict) { if (verdict !== 'isolated') throw new Error(`isolation not shown (verdict: ${String(verdict)}); refusing to launch`); return true; }

const me = fileURLToPath(import.meta.url);
if (process.argv[2] === 'client') {
  // THE CONFINED CHILD: try TCP and UDP to each endpoint and report what happened.
  const targets = JSON.parse(process.argv[3]);
  const tcp = (host, port) => new Promise((res) => { const s = net.connect({ host, port, timeout: 1500 }); let done = false; const end = (v) => { if (!done) { done = true; try { s.destroy(); } catch { /* */ } res(v); } };
    s.on('connect', () => { s.write('hi'); }); s.on('data', () => end('ok')); s.on('error', (e) => end('refused:' + (e.code || 'ERR'))); s.on('timeout', () => end('timeout')); });
  const udp = (host, port) => new Promise((res) => { const s = dgram.createSocket('udp4'); let done = false; const end = (v) => { if (!done) { done = true; try { s.close(); } catch { /* */ } res(v); } };
    s.on('message', () => end('ok')); s.on('error', (e) => end('refused:' + (e.code || 'ERR')));
    try { s.send('hi', port, host, (e) => { if (e) end('refused:' + (e.code || 'ERR')); }); } catch (e) { end('refused:' + (e.code || 'ERR')); }
    setTimeout(() => end('timeout'), 1500); });
  const out = {};
  for (const [name, t] of Object.entries(targets)) out[name] = { tcp: await tcp(t.host, t.tcp), udp: await udp(t.host, t.udp) };
  // can it LISTEN on a non-loopback address?
  out.bindWide = await new Promise((res) => { const s = net.createServer(); s.on('error', (e) => res('refused:' + (e.code || 'ERR'))); s.listen(0, '0.0.0.0', () => { s.close(); res('ok'); }); });
  out.bindLoop = await new Promise((res) => { const s = net.createServer(); s.on('error', (e) => res('refused:' + (e.code || 'ERR'))); s.listen(0, '127.0.0.1', () => { s.close(); res('ok'); }); });
  console.log(JSON.stringify(out)); process.exit(0);
}

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const lan = Object.values(os.networkInterfaces()).flat().find((i) => i && i.family === 'IPv4' && !i.internal)?.address ?? null;
console.log('test-confinement: loopback-only networking for a child process, on disposable fixtures (nothing outside this Mac is contacted)');
if (!lan) { console.log('  no non-loopback address on this machine: the DENIED half cannot be shown here'); process.exit(2); }
const servers = [];
const echo = async (host) => {
  const t = net.createServer((s) => s.on('data', (d) => s.write(d))); await new Promise((r) => t.listen(0, host, r));
  const u = dgram.createSocket('udp4'); u.on('message', (m, r) => u.send(m, r.port, r.address)); await new Promise((r) => u.bind(0, host, r));
  servers.push(t, u); return { host, tcp: t.address().port, udp: u.address().port };
};
const targets = { loopback: await echo('127.0.0.1'), ownInterface: await echo(lan) };
const runChild = (confined) => new Promise((res) => {
  const args = confined ? ['-p', LOOPBACK_ONLY_PROFILE, process.execPath, me, 'client', JSON.stringify(targets)] : [me, 'client', JSON.stringify(targets)];
  const c = spawn(confined ? '/usr/bin/sandbox-exec' : process.execPath, args, { stdio: ['ignore', 'pipe', 'pipe'] });
  let out = '', err = ''; c.stdout.on('data', (d) => { out += d; }); c.stderr.on('data', (d) => { err += d; });
  c.on('close', (code) => { let j = null; try { j = JSON.parse(out.trim().split('\n').pop()); } catch { /* */ } res({ code, j, err: err.slice(0, 200) }); });
});
const free = await runChild(false), conf = await runChild(true);
check('1 CONTROL, no confinement: the child reaches BOTH endpoints over TCP and UDP, the loopback one and the one on this Mac\'s own interface. So a refusal below is the profile\'s doing, not a dead fixture',
  free.j && free.j.loopback.tcp === 'ok' && free.j.loopback.udp === 'ok' && free.j.ownInterface.tcp === 'ok' && free.j.ownInterface.udp === 'ok', JSON.stringify(free.j) + free.err);
check('2 CONFINED, loopback PERMITTED: under the profile the child still reaches the loopback endpoint over TCP and over UDP, and can listen on loopback',
  conf.j && conf.j.loopback.tcp === 'ok' && conf.j.loopback.udp === 'ok' && conf.j.bindLoop === 'ok', JSON.stringify(conf.j) + conf.err);
// WHAT THE PROFILE DOES NOT DO, found by running this (2026-12-24). In the sandbox language "localhost" means THIS
// HOST, not the loopback interface: the same rules permit this Mac's own interface address and a bind on every
// interface. So THIS profile cannot pin a process to 127.0.0.1. Whether it keeps a process from reaching ANOTHER
// machine, or another machine from reaching it, was NOT tested in either direction: no off-host target is used.
check('3 CONFINED, and NOT pinned to loopback: under the same profile the child ALSO reaches this Mac\'s own non-loopback address over TCP and UDP, and may listen on every interface. The profile does not separate loopback from this machine\'s other addresses. This check records that limit; it is not a success',
  conf.j && conf.j.ownInterface.tcp === 'ok' && conf.j.ownInterface.udp === 'ok' && conf.j.bindWide === 'ok', JSON.stringify(conf.j && { own: conf.j.ownInterface, bindWide: conf.j.bindWide }) + conf.err);
const none = await new Promise((res) => { const c = spawn('/usr/bin/sandbox-exec', ['-p', '(version 1)(allow default)(deny network*)', process.execPath, me, 'client', JSON.stringify(targets)], { stdio: ['ignore', 'pipe', 'pipe'] }); let out = ''; c.stdout.on('data', (d) => { out += d; }); c.on('close', () => { try { res(JSON.parse(out.trim().split('\n').pop())); } catch { res(null); } }); });
check('4 the sandbox DOES bite: under a profile that denies all networking the same child is refused on loopback too, TCP, UDP and listen. So check 3 is the meaning of "localhost" in the profile, not a profile that failed to load',
  none && /^refused/.test(none.loopback.tcp) && /^refused/.test(none.loopback.udp) && /^refused/.test(none.bindLoop), JSON.stringify(none));
console.log('     NOT TESTED, in either direction: traffic to or from ANOTHER machine. No off-host target is used here.');
// THE VERDICT a launcher reads. 'isolated' only if, under the profile, loopback works AND the own-interface endpoint is
// refused on TCP and UDP AND a wildcard listen is refused. Anything not observed is 'unknown'.
const verdict = !conf.j ? 'unknown' : ((conf.j.loopback.tcp === 'ok' && conf.j.loopback.udp === 'ok' && /^refused/.test(conf.j.ownInterface.tcp) && /^refused/.test(conf.j.ownInterface.udp) && /^refused/.test(conf.j.bindWide)) ? 'isolated' : 'not-isolated');
console.log(`ISOLATION VERDICT: ${verdict}`);
let refused = false; try { requireIsolation(verdict); } catch { refused = true; }
check('5 THE VERDICT IS ITS OWN LINE AND A LAUNCHER CANNOT MISREAD IT: with loopback isolation disproved the verdict printed is not-isolated, and requireIsolation refuses it, as it refuses unknown and anything that is not exactly isolated. Checks 1 to 4 passing says the diagnostic ran, never that the process is confined to loopback',
  verdict === 'not-isolated' && refused && (() => { for (const v of ['unknown', 'not-isolated', '', null, undefined, 'ISOLATED']) { try { requireIsolation(v); return false; } catch { /* refused */ } } try { requireIsolation('isolated'); return true; } catch { return false; } })(), JSON.stringify({ verdict, refused }));
console.log(`     observed under confinement: loopback tcp ${conf.j?.loopback.tcp}, udp ${conf.j?.loopback.udp}; own interface tcp ${conf.j?.ownInterface.tcp}, udp ${conf.j?.ownInterface.udp}; listen on all interfaces: ${conf.j?.bindWide}`);
for (const s of servers) { try { s.close(); } catch { /* */ } }
console.log(`\ntest-confinement: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
