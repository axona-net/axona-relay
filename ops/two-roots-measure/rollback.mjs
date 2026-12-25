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
//     AND the link cut's control file: two controls, both removed, each reported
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
import { readFileSync, writeFileSync, existsSync, mkdirSync, rmSync, readdirSync, openSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { randomBytes } from 'node:crypto';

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

const EXPECT = 6;   // the testnet fleet: three relays on each bridge. A record of any other size is not a record.
const cmdOf = (pid) => sh('ps', ['-o', 'command=', '-p', String(pid)]);
const flagAll = (rest, name) => rest.flatMap((a, i) => (a === name && rest[i + 1] !== undefined ? [rest[i + 1]] : []));
// A process is a RELAY OF THIS RUN only if it runs the relay entry point from a
// directory the record names: the recorded build's, or a declared build under test.
// A pid file can go stale and the number be reused by anything; nothing is signalled
// on the strength of a number alone.
const ownedRelay = (d, r, snap) => !!d && !!d.cwd && [r.cwd, ...(snap.testCwds || [])].includes(d.cwd) && /(^|\s)src\/index\.js(\s|$)/.test(d.command);
const validRecord = (snap) => {
  const rs = Array.isArray(snap?.relays) ? snap.relays : [];
  if (typeof snap?.runId !== 'string' || snap.runId.length < 16) return 'no run id';
  if (rs.length !== EXPECT) return `${rs.length} relays recorded, ${EXPECT} required`;
  if (new Set(rs.map((r) => r.name)).size !== EXPECT || new Set(rs.map((r) => r.pidfile)).size !== EXPECT) return 'relay names or pid files are not unique';
  if (!(snap.verify?.urls?.length >= 1) || !(snap.verify?.commands?.length >= 1)) return 'no service check recorded (at least one health url and one command are required)';
  return null;
};
// PROCESS IDENTITY. A pid is a number the system reuses. A process is known by its pid
// AND the time it started, and both are written in the run's MANIFEST when this run
// starts it (or is told of it by `register`). Before any signal the process at that pid
// must have the SAME start time as the manifest says. A relay in an allowed directory
// that the manifest does not name is somebody's, not this run's, and is left alone.
const startOf = (pid) => sh('ps', ['-o', 'lstart=', '-p', String(pid)]) || null;
const manifestOf = (dir, runId) => { try { const m = J(join(dir, 'manifest.json')); return m.runId === runId ? m : { runId, slots: {}, probes: {} }; } catch { return { runId, slots: {}, probes: {} }; } };
const saveManifest = (dir, m) => writeFileSync(join(dir, 'manifest.json'), JSON.stringify(m, null, 1));
const isThat = (rec) => !!rec && alive(rec.pid) && !!rec.start && startOf(rec.pid) === rec.start;
const watchdogOf = (dir) => { try { return J(join(dir, 'watchdog.json')); } catch { return null; } };
const isWatchdog = (w, dir, runId) => { if (!w || !isThat(w)) return false; const c = cmdOf(w.pid); return c.includes('rollback.mjs') && c.includes(' watchdog ') && c.includes(dir) && c.includes(runId); };

async function snapshot(dir, rest) {
  mkdirSync(dir, { recursive: true });
  const urls = flagAll(rest, '--url'), commands = flagAll(rest, '--cmd');
  const testCwds = flagAll(rest, '--test-cwd').map((d) => { try { return realpathSync(d); } catch { throw new Error(`snapshot: --test-cwd ${d} does not exist`); } });   // as the system reports a working directory
  const pairs = rest.filter((a, i) => !a.startsWith('--') && !(i > 0 && ['--url', '--cmd', '--test-cwd'].includes(rest[i - 1])));
  const old = watchdogOf(dir);
  if (old && isWatchdog(old, dir, old.runId)) throw new Error('snapshot: a watchdog of an earlier run is still armed in this state directory; restore and disarm it first');
  if (pairs.length !== EXPECT) throw new Error(`snapshot: ${pairs.length} relays named, ${EXPECT} required`);
  if (urls.length < 1 || commands.length < 1) throw new Error('snapshot: at least one --url (health check) and one --cmd (service check) are required; a restore with nothing to check verifies nothing');
  const relays = [];
  for (const p of pairs) {
    const [name, pidfile] = p.split('=');
    const pid = readPid(pidfile);
    if (!alive(pid)) throw new Error(`snapshot: ${name} is not running (pidfile ${pidfile})`);
    const d = describe(pid);
    if (!d.cwd) throw new Error(`snapshot: cannot read the working directory of ${name}`);
    if (!/(^|\s)src\/index\.js(\s|$)/.test(d.command)) throw new Error(`snapshot: ${name} is not a relay process`);
    relays.push({ name, pidfile, log: pidfile.replace(/\.pid$/, '.log'), pid, start: startOf(pid), ...d });
  }
  if (new Set(relays.map((r) => r.pid)).size !== EXPECT) throw new Error('snapshot: two names share one process');
  const snap = { runId: randomBytes(12).toString('hex'), at: Date.now(), relays, control: join(dir, 'control.json'), linkControl: join(dir, 'link-control.json'), probes: join(dir, 'probes'), testCwds, verify: { urls, commands } };
  const bad = validRecord(snap); if (bad) throw new Error(`snapshot: ${bad}`);
  // A result on disk belongs to an EARLIER record. It is moved aside, never left
  // where a disarm of this run could read it.
  if (existsSync(join(dir, 'result.json'))) { const prev = (() => { try { return J(join(dir, 'result.json')); } catch { return {}; } })(); writeFileSync(join(dir, `result.previous-${prev.runId || 'unbound'}-${Date.now()}.json`), JSON.stringify(prev)); rmSync(join(dir, 'result.json'), { force: true }); }
  rmSync(join(dir, 'watchdog.json'), { force: true });
  writeFileSync(join(dir, 'snapshot.json'), JSON.stringify(snap, null, 1));
  saveManifest(dir, { runId: snap.runId, slots: {}, probes: {} });   // an empty manifest for THIS run; an earlier run's is gone
  console.log(`snapshot: ${relays.length} relays recorded, run ${snap.runId.slice(0, 8)}`);
}

function startRelay(r) {
  const [bin, ...args] = r.command.split(' ');
  const out = openSync(r.log, 'a');
  // The restored relay gets the RECORDED settings and nothing of ours: every relay
  // setting and every TWO_ROOTS_* variable is stripped from this process's own
  // environment first. Otherwise a setting the original relay did not have, or the
  // fault-switch preload itself, would be inherited from whoever runs the restore.
  const base = Object.fromEntries(Object.entries(process.env).filter(([k]) => !ALLOW.test(k) && !/^TWO_ROOTS_/.test(k)));
  const child = spawn(bin, args, { cwd: r.cwd, env: { ...base, ...r.env }, detached: true, stdio: ['ignore', out, out] });
  child.unref();
  writeFileSync(r.pidfile, String(child.pid));
  return child.pid;
}
/** Stop a process this run owns. Returns true only when it is SEEN gone. */
async function stopPid(pid) {
  if (!alive(pid)) return true;
  try { process.kill(pid, 'SIGTERM'); } catch { /* gone */ }
  for (let i = 0; i < 50 && alive(pid); i++) await sleep(100);
  if (alive(pid)) { try { process.kill(pid, 'SIGKILL'); } catch { /* gone */ } }
  for (let i = 0; i < 30 && alive(pid); i++) await sleep(100);
  return !alive(pid);
}
async function okUrl(u) { try { const c = new AbortController(); const t = setTimeout(() => c.abort(), 8000); const r = await fetch(u, { signal: c.signal }); clearTimeout(t); return r.status === 200; } catch { return false; } }

async function restore(dir, by) {
  const snap = J(join(dir, 'snapshot.json'));
  const lock = join(dir, 'restore.lock');
  // ONE restore at a time. A second caller waits for the first and reports ITS result,
  // and only a result of THIS record written AFTER this call began.
  const startAt = Date.now();
  for (let waited = 0; ; waited += 200) {
    try { mkdirSync(lock); writeFileSync(join(lock, 'owner'), `${process.pid} ${by}`); break; }
    catch {
      const owner = parseInt((() => { try { return readFileSync(join(lock, 'owner'), 'utf8'); } catch { return ''; } })(), 10);
      if (Number.isInteger(owner) && !alive(owner)) { rmSync(lock, { recursive: true, force: true }); continue; }   // a dead cleanup's lock
      if (waited > 120_000) throw new Error('restore: another cleanup held the lock for two minutes');
      await sleep(200);
      if (!existsSync(lock) && existsSync(join(dir, 'result.json'))) {
        const r = J(join(dir, 'result.json'));
        if (r.runId !== snap.runId || !(Number(r.at) >= startAt)) continue;   // stale or another record's: take the lock and restore
        console.log(`restore (${by}): another cleanup finished first: ok=${r.ok}`); return r.ok;
      }
    }
  }
  const steps = [];
  let ok = true;
  try {
    // 1 the fault switch off. This is done whatever else is wrong with the record.
    const control = snap.control || join(dir, 'control.json');
    if (existsSync(control)) { rmSync(control, { force: true }); steps.push('control file removed'); } else steps.push('control file already absent');
    // THE LINK CUT IS A SEPARATE CONTROL (Aster 0a370861, 1; Orion 580d0167). Removing the frame control releases no link.
    // A relay with no link control file cuts nothing, so removing the file IS the release; the restart below ends any cut still held in memory.
    const linkControl = snap.linkControl || join(dir, 'link-control.json');
    if (existsSync(linkControl)) { rmSync(linkControl, { force: true }); steps.push('link-cut control file removed'); } else steps.push('link-cut control file already absent');
    if (existsSync(control) || existsSync(linkControl)) { ok = false; steps.push('VERIFY FAILED: a control file is still present'); }
    const bad = validRecord(snap);
    if (bad) throw new Error(`the record is not usable: ${bad}. Nothing was stopped, started or verified`);
    // 2 probes of THIS run stopped. A probe is started with the run id on its command line.
    const man = manifestOf(dir, snap.runId);
    let probes = 0;
    // (a) every probe the manifest names, found by pid AND start time
    for (const [f, rec] of Object.entries(man.probes)) {
      if (isThat(rec) && cmdOf(rec.pid).includes(snap.runId)) { if (await stopPid(rec.pid)) probes++; else { ok = false; steps.push(`probe ${f} did NOT exit`); } }
      delete man.probes[f];
    }
    // (b) a pid file in the probes directory that the manifest does not vouch for is removed, and its process left alone
    if (existsSync(snap.probes)) for (const f of readdirSync(snap.probes)) if (f.endsWith('.pid')) {
      const pid = readPid(join(snap.probes, f));
      if (alive(pid)) steps.push(`probe file ${f} names a process the manifest of this run does not: NOT signalled`);
      rmSync(join(snap.probes, f), { force: true });
    }
    saveManifest(dir, man);
    steps.push(`probes stopped: ${probes}`);
    // 3 relays as recorded
    let left = 0, restarted = 0;
    for (const r of snap.relays) {
      const pid = readPid(r.pidfile);
      const rec = man.slots[r.name] ?? null;                      // what THIS run started, or was told of, in this slot
      if (alive(pid) && same(describe(pid), r)) { left++; continue; }
      // The slot's own process, by the manifest: pid AND start time AND a relay in an allowed directory.
      let blocked = false;
      if (isThat(rec)) {
        if (ownedRelay(describe(rec.pid), r, snap)) { if (!(await stopPid(rec.pid))) { ok = false; blocked = true; steps.push(`${r.name}: the relay under test did NOT exit; the recorded relay was NOT started beside it`); } }
        else steps.push(`${r.name}: the manifest's process is no longer a relay: NOT signalled`);
      }
      // What the pid file names, when that is something else: never signalled.
      if (alive(pid) && !(rec && rec.pid === pid)) steps.push(`${r.name}: the pid file names a process the manifest of this run does not: NOT signalled`);
      if (blocked) continue;
      const np = startRelay(r); restarted++;
      man.slots[r.name] = { pid: np, start: startOf(np), role: 'restored' };
      saveManifest(dir, man);
    }
    steps.push(`relays left as they were: ${left}; restarted on the recorded build and settings: ${restarted}`);
    // 4 verify
    await sleep(Number(process.env.TWO_ROOTS_SETTLE_MS ?? 3000));
    const down = snap.relays.filter((r) => { const pid = readPid(r.pidfile); return !(alive(pid) && same(describe(pid), r)); }).map((r) => r.name);
    if (down.length) { ok = false; steps.push(`VERIFY FAILED: not running as recorded: ${down.join(', ')}`); } else steps.push(`verify: ${snap.relays.length} relays running as recorded`);
    if (new Set(snap.relays.map((r) => readPid(r.pidfile))).size !== EXPECT) { ok = false; steps.push('VERIFY FAILED: the pid files do not name six different processes'); }
    // no relay of a build under test may be left running, whether or not a pid file names it
    const strays = sh('pgrep', ['-f', 'src/index.js']).split('\n').map((x) => parseInt(x, 10)).filter((x) => Number.isInteger(x) && alive(x)).filter((x) => { const d = describe(x); return !!d.cwd && (snap.testCwds || []).includes(d.cwd) && /(^|\s)src\/index\.js(\s|$)/.test(d.command); });
    if (strays.length) { ok = false; steps.push(`VERIFY FAILED: ${strays.length} relay(s) of a build under test still running`); } else steps.push('verify: no relay of a build under test is running');
    for (const u of snap.verify.urls) { const good = await okUrl(u); if (!good) ok = false; steps.push(`verify: health ${new URL(u).host} ${good ? '200' : 'NOT 200'}`); }
    for (const c of snap.verify.commands) {
      let good = true; try { execFileSync('/bin/sh', ['-c', c], { stdio: 'ignore', timeout: 120_000 }); } catch { good = false; }
      if (!good) ok = false; steps.push(`verify: command ${good ? 'passed' : 'FAILED'}: ${c.slice(0, 60)}`);
    }
  } catch (e) { ok = false; steps.push(`ERROR: ${String(e?.message || e)}`); }
  const result = { ok, by, at: Date.now(), runId: snap.runId ?? null, snapshotAt: snap.at ?? null, steps };
  writeFileSync(join(dir, 'result.json'), JSON.stringify(result, null, 1));
  rmSync(lock, { recursive: true, force: true });
  console.log(`restore (${by}): ${ok ? 'VERIFIED' : 'FAILED'}\n  ` + steps.join('\n  '));
  return ok;
}

function arm(dir, seconds) {
  const snap = J(join(dir, 'snapshot.json'));
  const bad = validRecord(snap); if (bad) { console.log(`arm REFUSED: ${bad}`); return false; }
  if (!(seconds > 0)) { console.log('arm REFUSED: a positive number of seconds is required'); return false; }
  const old = watchdogOf(dir);
  if (old && isWatchdog(old, dir, old.runId)) { console.log('arm REFUSED: a watchdog is already armed in this state directory'); return false; }
  const out = openSync(join(dir, 'watchdog.log'), 'a');
  const child = spawn(process.execPath, [new URL(import.meta.url).pathname, 'watchdog', dir, String(seconds), snap.runId], { detached: true, stdio: ['ignore', out, out] });
  child.unref();
  writeFileSync(join(dir, 'watchdog.json'), JSON.stringify({ pid: child.pid, start: startOf(child.pid), runId: snap.runId, armedAt: Date.now(), seconds }));
  writeFileSync(join(dir, 'watchdog.pid'), String(child.pid));
  console.log(`watchdog armed for run ${snap.runId.slice(0, 8)}: restores in ${seconds} s unless disarmed`);
  return true;
}
async function disarm(dir) {
  const snap = J(join(dir, 'snapshot.json'));
  const r = existsSync(join(dir, 'result.json')) ? J(join(dir, 'result.json')) : null;
  const w = watchdogOf(dir);
  const refuse = (why) => { console.log(`disarm REFUSED: ${why}; the watchdog stays armed`); return false; };
  if (!r || r.ok !== true) return refuse('no verified restore on record');
  if (r.runId !== snap.runId) return refuse('the result on record belongs to another run');
  if (!(Number(r.at) >= Number(snap.at))) return refuse('the result on record is older than this record');
  if (w && w.runId !== snap.runId) return refuse('the watchdog on record belongs to another run');
  if (w && !(Number(r.at) >= Number(w.armedAt))) return refuse('the result on record is older than the watchdog');
  if (w && alive(w.pid)) {
    if (!isWatchdog(w, dir, snap.runId)) console.log('the recorded watchdog pid now names another process: NOT signalled');
    else if (!(await stopPid(w.pid))) return refuse('the watchdog did not exit');
  }
  rmSync(join(dir, 'watchdog.pid'), { force: true }); rmSync(join(dir, 'watchdog.json'), { force: true });
  console.log('watchdog disarmed after a verified restore of this run');
  return true;
}

const [cmd, dir, ...rest] = process.argv.slice(2);
try {
  if (cmd === 'snapshot') await snapshot(dir, rest);
  else if (cmd === 'arm') process.exit(arm(dir, Number(rest[0])) ? 0 : 1);
  else if (cmd === 'watchdog') {
    await sleep(Number(rest[0]) * 1000);
    const snap = J(join(dir, 'snapshot.json'));
    if (snap.runId !== rest[1]) { console.log('watchdog: the record in this directory belongs to another run; nothing done'); process.exit(3); }
    const ok = await restore(dir, 'watchdog'); process.exit(ok ? 0 : 1);
  }
  else if (cmd === 'restore') { const i = rest.indexOf('--by'); const ok = await restore(dir, i >= 0 ? rest[i + 1] : 'controller'); process.exit(ok ? 0 : 1); }
  else if (cmd === 'disarm') process.exit((await disarm(dir)) ? 0 : 1);
  else if (cmd === 'register' || cmd === 'register-probe') {
    // The controller tells the run what it started: `register <dir> <slot> <pid>` for a relay under test,
    // `register-probe <dir> <name> <pid>` for a probe. The pid's START TIME is read now and kept with it.
    const snap = J(join(dir, 'snapshot.json')); const [name, pidStr] = rest; const pid = parseInt(pidStr, 10);
    if (!alive(pid)) throw new Error(`${cmd}: ${pid} is not running`);
    const man = manifestOf(dir, snap.runId);
    if (cmd === 'register') {
      const r = snap.relays.find((x) => x.name === name); if (!r) throw new Error(`register: ${name} is not a slot of this record`);
      const d = describe(pid);
      if (!(snap.testCwds || []).includes(d.cwd) || !/(^|\s)src\/index\.js(\s|$)/.test(d.command)) throw new Error(`register: ${pid} is not a relay in a declared build under test`);
      if (Object.entries(man.slots).some(([n, x]) => n !== name && x.pid === pid)) throw new Error('register: that process is already another slot\'s');
      man.slots[name] = { pid, start: startOf(pid), role: 'under-test' };
    } else {
      if (!cmdOf(pid).includes(snap.runId)) throw new Error('register-probe: the process does not carry this run\'s id on its command line');
      man.probes[name] = { pid, start: startOf(pid) };
    }
    saveManifest(dir, man); console.log(`${cmd}: ${name} recorded`);
  }
  else { console.error('usage: rollback.mjs snapshot|register|register-probe|arm|restore|disarm <stateDir> ...'); process.exit(2); }
} catch (e) { console.error(String(e?.message || e)); process.exit(1); }
