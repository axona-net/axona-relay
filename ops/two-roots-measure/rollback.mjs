#!/usr/bin/env node
// =====================================================================
// rollback.mjs — snapshot, watchdog and restore for the Two-Roots testnet
// measurement (plan v0.3). TEST TOOLING. It acts only on processes named in
// its own state directory.
//
//   node rollback.mjs snapshot <stateDir> <name=pidfile>...   record what runs now
//   node rollback.mjs arm      <stateDir> <seconds>           start the independent watchdog
//   node rollback.mjs restore  <stateDir> [--by <who>]        put it all back, verify, report
//   node rollback.mjs disarm   <stateDir>                     stop the watchdog (only after a verified restore)
//
// THE SNAPSHOT holds, per relay: name, pidfile, working directory, command,
// that directory's git commit, the log file, and the values of an ALLOWLIST of
// settings (CUTOVER, BRIDGE_URL, RELAY_*, ...). No other environment variable
// is read into it: the relays inherit session variables that include a token,
// and none of those is stored or printed.
//
// RESTORE is idempotent and safe to run twice at once (a lock directory):
//   1 remove the fault switch's control file (queued delayed sends are discarded)
//   2 stop every probe the run started
//   3 for each relay: if the process at its pidfile already matches the
//     snapshot (directory, commit, allowlisted settings), leave it; otherwise
//     stop what is there and start the snapshot's
//   4 VERIFY: every relay process alive; every health URL answers 200; every
//     verify command exits 0
//   5 write result.json. ok:false is a FAILURE and exits 1; the watchdog is
//     disarmed only by `disarm`, which refuses unless result.json says ok.
// =====================================================================
import { execFileSync, spawn } from 'node:child_process';
import { readFileSync, writeFileSync, existsSync, mkdirSync, rmSync, readdirSync, openSync, statSync } from 'node:fs';
import { join } from 'node:path';

const ALLOW = /^(CUTOVER|BRIDGE_URL|ANNOUNCE_NEW_ONLY|ATTACH_ECHO|BEACON_[A-Z_]+|RELAY_[A-Z0-9_]+|RETURN_ROUTE|REPLICA_INHERIT|NODE_USE_SYSTEM_CA|STEPDOWN_HOLD_MS|REGION_[A-Z_]+|MERGE_[A-Z_]+|TWO_ROOTS_SANDBOX_[A-Z_]+)$/;
const DENY = /(TOKEN|SECRET|PASS|AUTH|SOCKET|KEY)/;
const sh = (cmd, args, opts = {}) => { try { return execFileSync(cmd, args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], ...opts }).trim(); } catch { return ''; } };
const alive = (pid) => { if (!Number.isInteger(pid) || pid <= 0) return false; try { process.kill(pid, 0); return true; } catch { return false; } };
const readPid = (f) => { try { return parseInt(readFileSync(f, 'utf8').trim(), 10); } catch { return NaN; } };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const J = (f) => JSON.parse(readFileSync(f, 'utf8'));

function describe(pid) {
  const cwd = sh('lsof', ['-a', '-p', String(pid), '-d', 'cwd', '-Fn']).split('\n').find((l) => l.startsWith('n'))?.slice(1) || null;
  const command = sh('ps', ['-o', 'command=', '-p', String(pid)]);
  const env = {};
  for (const tok of sh('ps', ['eww', '-o', 'command=', '-p', String(pid)]).split(' ')) {
    const i = tok.indexOf('='); if (i <= 0) continue;
    const k = tok.slice(0, i);
    if (ALLOW.test(k) && !DENY.test(k)) env[k] = tok.slice(i + 1);
  }
  const commit = cwd ? sh('git', ['-C', cwd, 'rev-parse', 'HEAD']) || null : null;
  return { cwd, command, env, commit };
}
const same = (a, b) => !!a && !!b && a.cwd === b.cwd && a.commit === b.commit && a.command === b.command && JSON.stringify(Object.entries(a.env).sort()) === JSON.stringify(Object.entries(b.env).sort());

async function snapshot(dir, pairs) {
  mkdirSync(dir, { recursive: true });
  const relays = [];
  for (const p of pairs) {
    const [name, pidfile] = p.split('=');
    const pid = readPid(pidfile);
    if (!alive(pid)) throw new Error(`snapshot: ${name} is not running (pidfile ${pidfile})`);
    const d = describe(pid);
    if (!d.cwd) throw new Error(`snapshot: cannot read the working directory of ${name}`);
    const log = pidfile.replace(/\.pid$/, '.log');
    relays.push({ name, pidfile, log, ...d });
  }
  const prev = existsSync(join(dir, 'snapshot.json')) ? J(join(dir, 'snapshot.json')) : {};
  const snap = { at: Date.now(), relays, control: prev.control ?? join(dir, 'control.json'), probes: prev.probes ?? join(dir, 'probes'), verify: prev.verify ?? { urls: [], commands: [] } };
  writeFileSync(join(dir, 'snapshot.json'), JSON.stringify(snap, null, 1));
  console.log(`snapshot: ${relays.length} relays recorded`);
}

function startRelay(r) {
  const [bin, ...args] = r.command.split(' ');
  const out = openSync(r.log, 'a');
  const child = spawn(bin, args, { cwd: r.cwd, env: { ...process.env, ...r.env }, detached: true, stdio: ['ignore', out, out] });
  child.unref();
  writeFileSync(r.pidfile, String(child.pid));
  return child.pid;
}
async function stopPid(pid) {
  if (!alive(pid)) return;
  try { process.kill(pid, 'SIGTERM'); } catch { /* gone */ }
  for (let i = 0; i < 50 && alive(pid); i++) await sleep(100);
  if (alive(pid)) { try { process.kill(pid, 'SIGKILL'); } catch { /* gone */ } }
}
async function okUrl(u) { try { const c = new AbortController(); const t = setTimeout(() => c.abort(), 8000); const r = await fetch(u, { signal: c.signal }); clearTimeout(t); return r.status === 200; } catch { return false; } }

async function restore(dir, by) {
  const snap = J(join(dir, 'snapshot.json'));
  const lock = join(dir, 'restore.lock');
  // ONE restore at a time. A second caller waits for the first and reports ITS result.
  for (let waited = 0; ; waited += 200) {
    try { mkdirSync(lock); writeFileSync(join(lock, 'owner'), `${process.pid} ${by}`); break; }
    catch {
      const owner = parseInt((() => { try { return readFileSync(join(lock, 'owner'), 'utf8'); } catch { return ''; } })(), 10);
      if (Number.isInteger(owner) && !alive(owner)) { rmSync(lock, { recursive: true, force: true }); continue; }   // a dead cleanup's lock
      if (waited > 120_000) throw new Error('restore: another cleanup held the lock for two minutes');
      await sleep(200);
      if (!existsSync(lock) && existsSync(join(dir, 'result.json'))) { const r = J(join(dir, 'result.json')); console.log(`restore (${by}): another cleanup finished first: ok=${r.ok}`); return r.ok; }
    }
  }
  const steps = [];
  let ok = true;
  try {
    // 1 the fault switch off
    if (existsSync(snap.control)) { rmSync(snap.control, { force: true }); steps.push('control file removed'); } else steps.push('control file already absent');
    // 2 probes stopped
    let probes = 0;
    if (existsSync(snap.probes)) for (const f of readdirSync(snap.probes)) if (f.endsWith('.pid')) { const pid = readPid(join(snap.probes, f)); if (alive(pid)) { await stopPid(pid); probes++; } rmSync(join(snap.probes, f), { force: true }); }
    steps.push(`probes stopped: ${probes}`);
    // 3 relays as recorded
    let left = 0, restarted = 0;
    for (const r of snap.relays) {
      const pid = readPid(r.pidfile);
      if (alive(pid) && same(describe(pid), r)) { left++; continue; }
      if (alive(pid)) await stopPid(pid);
      startRelay(r); restarted++;
    }
    steps.push(`relays left as they were: ${left}; restarted on the recorded build and settings: ${restarted}`);
    // 4 verify
    await sleep(Number(process.env.TWO_ROOTS_SETTLE_MS ?? 3000));
    const down = snap.relays.filter((r) => { const pid = readPid(r.pidfile); return !(alive(pid) && same(describe(pid), r)); }).map((r) => r.name);
    if (down.length) { ok = false; steps.push(`VERIFY FAILED: not running as recorded: ${down.join(', ')}`); } else steps.push(`verify: ${snap.relays.length} relays running as recorded`);
    for (const u of snap.verify?.urls || []) { const good = await okUrl(u); if (!good) ok = false; steps.push(`verify: health ${new URL(u).host} ${good ? '200' : 'NOT 200'}`); }
    for (const c of snap.verify?.commands || []) {
      let good = true; try { execFileSync('/bin/sh', ['-c', c], { stdio: 'ignore', timeout: 120_000 }); } catch { good = false; }
      if (!good) ok = false; steps.push(`verify: command ${good ? 'passed' : 'FAILED'}: ${c.slice(0, 60)}`);
    }
  } catch (e) { ok = false; steps.push(`ERROR: ${String(e?.message || e)}`); }
  const result = { ok, by, at: Date.now(), steps };
  writeFileSync(join(dir, 'result.json'), JSON.stringify(result, null, 1));
  rmSync(lock, { recursive: true, force: true });
  console.log(`restore (${by}): ${ok ? 'VERIFIED' : 'FAILED'}\n  ` + steps.join('\n  '));
  return ok;
}

function arm(dir, seconds) {
  const out = openSync(join(dir, 'watchdog.log'), 'a');
  const child = spawn(process.execPath, [new URL(import.meta.url).pathname, 'watchdog', dir, String(seconds)], { detached: true, stdio: ['ignore', out, out] });
  child.unref();
  writeFileSync(join(dir, 'watchdog.pid'), String(child.pid));
  console.log(`watchdog armed: restores in ${seconds} s unless disarmed (pid file written)`);
}
function disarm(dir) {
  const r = existsSync(join(dir, 'result.json')) ? J(join(dir, 'result.json')) : null;
  if (!r || r.ok !== true) { console.log('disarm REFUSED: no verified restore on record; the watchdog stays armed'); return false; }
  const pid = readPid(join(dir, 'watchdog.pid'));
  if (alive(pid)) { try { process.kill(pid, 'SIGTERM'); } catch { /* gone */ } }
  rmSync(join(dir, 'watchdog.pid'), { force: true });
  console.log('watchdog disarmed after a verified restore');
  return true;
}

const [cmd, dir, ...rest] = process.argv.slice(2);
if (cmd === 'snapshot') await snapshot(dir, rest);
else if (cmd === 'arm') arm(dir, Number(rest[0]));
else if (cmd === 'watchdog') { await sleep(Number(rest[0]) * 1000); const ok = await restore(dir, 'watchdog'); process.exit(ok ? 0 : 1); }
else if (cmd === 'restore') { const i = rest.indexOf('--by'); const ok = await restore(dir, i >= 0 ? rest[i + 1] : 'controller'); process.exit(ok ? 0 : 1); }
else if (cmd === 'disarm') process.exit(disarm(dir) ? 0 : 1);
else { console.error('usage: rollback.mjs snapshot|arm|restore|disarm <stateDir> ...'); process.exit(2); }
