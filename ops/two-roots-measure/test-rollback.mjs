#!/usr/bin/env node
// Local validation of rollback.mjs in a SANDBOX of dummy processes. No relay,
// no testnet, no network beyond a loopback health server it starts itself.
// Run: node ops/two-roots-measure/test-rollback.mjs
import { execFileSync, spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, rmSync, openSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import http from 'node:http';

const here = dirname(fileURLToPath(import.meta.url));
const RB = join(here, 'rollback.mjs');
let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const alive = (pid) => { try { process.kill(pid, 0); return true; } catch { return false; } };
const pidOf = (f) => parseInt(readFileSync(f, 'utf8'), 10);
const run = (args, env = {}) => { try { return { code: 0, out: execFileSync(process.execPath, [RB, ...args], { encoding: 'utf8', env: { ...process.env, TWO_ROOTS_SETTLE_MS: '300', ...env } }) }; } catch (e) { return { code: e.status ?? 1, out: String(e.stdout || '') + String(e.stderr || '') }; } };
const runAsync = (args, env = {}) => new Promise((res) => { const c = spawn(process.execPath, [RB, ...args], { env: { ...process.env, TWO_ROOTS_SETTLE_MS: '300', ...env } }); let out = ''; c.stdout.on('data', (d) => { out += d; }); c.on('close', (code) => res({ code, out })); });

const root = mkdtempSync(join(tmpdir(), 'two-roots-rb-'));
const orig = join(root, 'build-original'), test = join(root, 'build-under-test'), run1 = join(root, 'run'), state = join(root, 'state');
for (const d of [orig, test, run1, state, join(state, 'probes')]) mkdirSync(d, { recursive: true });
for (const d of [orig, test]) {
  mkdirSync(join(d, 'src'));
  writeFileSync(join(d, 'src/index.js'), 'setInterval(() => {}, 1000);\n');
  execFileSync('git', ['init', '-q'], { cwd: d }); execFileSync('git', ['add', '.'], { cwd: d });
  execFileSync('git', ['-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '-m', d === orig ? 'original' : 'under test'], { cwd: d });
}
const NAMES = ['relay-b1-1', 'relay-b1-2', 'relay-b1-3', 'relay-b2-1', 'relay-b2-2', 'relay-b2-3'];
const pf = (n) => join(run1, `${n}.pid`);
const startDummy = (n, cwd, env) => { const out = openSync(join(run1, `${n}.log`), 'a'); const c = spawn('node', ['src/index.js'], { cwd, env: { ...process.env, ...env }, detached: true, stdio: ['ignore', out, out] }); c.unref(); writeFileSync(pf(n), String(c.pid)); return c.pid; };
const cwdOf = (pid) => execFileSync('lsof', ['-a', '-p', String(pid), '-d', 'cwd', '-Fn'], { encoding: 'utf8' }).split('\n').find((l) => l.startsWith('n'))?.slice(1);
const allIn = (suffix) => { let out = ''; try { out = execFileSync('pgrep', ['-f', 'node src/index.js'], { encoding: 'utf8' }); } catch { /* none */ } return out.split('\n').map((s) => parseInt(s, 10)).filter((p) => Number.isInteger(p) && alive(p)).filter((p) => { try { const c = cwdOf(p); return !!c && c.startsWith(root.replace(/^\/var\//, '/private/var/')) || (c || '').startsWith(root) ? (c || '').endsWith(suffix) : false; } catch { return false; } }); };
const everStarted = [];
const track = (pid) => { everStarted.push(pid); return pid; };
let healthy = true;
const server = http.createServer((req, res) => { res.statusCode = healthy ? 200 : 500; res.end('x'); });
await new Promise((r) => server.listen(0, '127.0.0.1', r));
const url = `http://127.0.0.1:${server.address().port}/healthz`;

console.log('test-rollback: snapshot, watchdog, restore, in a sandbox of dummy processes');
// The "original" fleet: six processes with production-like settings, plus a variable that must never be stored.
for (const n of NAMES) track(startDummy(n, orig, { CUTOVER: '1', RELAY_TUI: '0', BRIDGE_URL: 'wss://sandbox.invalid', TWO_ROOTS_SANDBOX_GROUP: n.slice(6, 8), FAKE_SESSION_TOKEN: 'do-not-store-me' }));
await sleep(300);
const originalPids = NAMES.map((n) => pidOf(pf(n)));
const SNAP = ['snapshot', state, '--test-cwd', test, '--url', url, '--cmd', `test -f "${join(state, 'snapshot.json')}"`, ...NAMES.map((n) => `${n}=${pf(n)}`)];
{ // 0 what is NOT a record
  const empty = join(root, 'empty-state'); mkdirSync(empty);
  const none = run(['snapshot', empty]);
  const five = run(['snapshot', empty, '--url', url, '--cmd', 'true', ...NAMES.slice(0, 5).map((n) => `${n}=${pf(n)}`)]);
  const twice = run(['snapshot', empty, '--url', url, '--cmd', 'true', ...NAMES.slice(0, 5).map((n) => `${n}=${pf(n)}`), `again=${pf(NAMES[0])}`]);
  const noCheck = run(['snapshot', empty, ...NAMES.map((n) => `${n}=${pf(n)}`)]);
  const wrote = existsSync(join(empty, 'snapshot.json'));
  // a record written by hand with no relays and no checks: the old script VERIFIED this
  writeFileSync(join(empty, 'snapshot.json'), JSON.stringify({ runId: 'a'.repeat(24), at: Date.now(), relays: [], control: join(empty, 'control.json'), probes: join(empty, 'probes'), verify: { urls: [], commands: [] } }));
  writeFileSync(join(empty, 'control.json'), '{"enabled":true}');
  writeFileSync(join(empty, 'link-control.json'), '{"enabled":true,"cutNodes":[]}');   // BOTH controls are on: the frame fault and the link cut
  const r = await runAsync(['restore', empty, '--by', 'controller']);
  const res = JSON.parse(readFileSync(join(empty, 'result.json'), 'utf8'));
  const a = run(['arm', empty, '600']); const d = run(['disarm', empty]);
  check('0 WHAT IS NOT A RECORD: a snapshot of zero relays, of five, of six names over five processes, or with no health url and service command is REFUSED and writes nothing. A record with no relays and no checks does not verify: the restore removes BOTH control files (one for the frame fault and one for the link cut, each reported as its own step), then FAILS and says nothing was verified; arm and disarm both refuse on it',
    none.code === 1 && five.code === 1 && twice.code === 1 && noCheck.code === 1 && wrote === false && r.code === 1 && res.ok === false && res.steps[0] === 'control file removed' && res.steps[1] === 'link-cut control file removed' && res.steps.some((x) => x.includes('not usable')) && !existsSync(join(empty, 'control.json')) && !existsSync(join(empty, 'link-control.json')) && a.code === 1 && d.code === 1 && !existsSync(join(empty, 'watchdog.json')),
    JSON.stringify({ none: none.code, five: five.code, twice: twice.code, noCheck: noCheck.code, wrote, r: r.code, steps: res.steps, a: a.code, d: d.code }));
}
const s = run(SNAP);
const snap = JSON.parse(readFileSync(join(state, 'snapshot.json'), 'utf8'));
check('1 SNAPSHOT records six relays: directory, command, git commit and the allowlisted settings. A variable outside the allowlist (a token) is in no part of the file',
  s.code === 0 && /^[0-9a-f]{24}$/.test(snap.runId) && snap.relays.length === 6 && snap.relays.every((r) => r.cwd.endsWith('build-original') && r.command === 'node src/index.js' && /^[0-9a-f]{40}$/.test(r.commit) && r.env.CUTOVER === '1' && r.env.RELAY_TUI === '0') && !readFileSync(join(state, 'snapshot.json'), 'utf8').includes('do-not-store-me') && !readFileSync(join(state, 'snapshot.json'), 'utf8').includes('TOKEN'),
  s.out.slice(0, 200));

// The "run": relays swapped to the build under test, the fault switch on, a probe running.
const swap = async () => { for (const n of NAMES) { const old = pidOf(pf(n)); try { process.kill(old, 'SIGKILL'); } catch { /* */ } const np = track(startDummy(n, test, { CUTOVER: '1', RELAY_TUI: '0', BRIDGE_URL: 'wss://sandbox.invalid', TWO_ROOTS_SANDBOX_GROUP: n.slice(6, 8), TWO_ROOTS_SANDBOX_FAULT: '1' })); await sleep(120); const g = run(['register', state, n, String(np)]); if (g.code !== 0) throw new Error('register failed: ' + g.out); } writeFileSync(join(state, 'control.json'), '{"enabled":true}'); const p = spawn('node', ['-e', 'setInterval(()=>{},1000)', 'probe', currentRun()], { detached: true, stdio: 'ignore' }); p.unref(); track(p.pid); writeFileSync(join(state, 'probes', 'publisher.pid'), String(p.pid)); await sleep(300); const g = run(['register-probe', state, 'publisher.pid', String(p.pid)]); if (g.code !== 0) throw new Error('register-probe failed: ' + g.out); return p.pid; };
const currentRun = () => JSON.parse(readFileSync(join(state, 'snapshot.json'), 'utf8')).runId;
const asRecorded = () => NAMES.every((n, i) => { const pid = pidOf(pf(n)); return alive(pid) && cwdOf(pid) === snap.relays[i].cwd; });
const count = (dirSuffix) => NAMES.filter((n) => { const pid = pidOf(pf(n)); return alive(pid) && cwdOf(pid).endsWith(dirSuffix); }).length;

{ // 2 a controller-run restore
  const probe = await swap();
  const before = { test: count('build-under-test'), control: existsSync(join(state, 'control.json')), probe: alive(probe) };
  const r = await runAsync(['restore', state, '--by', 'controller']);
  const res = JSON.parse(readFileSync(join(state, 'result.json'), 'utf8'));
  check('2 RESTORE by the controller: the control file is removed FIRST, the probe is stopped, all six relays are back on the recorded directory and settings, the health check and the verify command pass, and result.json says ok',
    before.test === 6 && before.control && before.probe && r.code === 0 && res.ok === true && res.steps[0] === 'control file removed' && !existsSync(join(state, 'control.json')) && !alive(probe) && asRecorded() && count('build-original') === 6 && res.steps.some((x) => x.includes('restarted on the recorded build and settings: 6')),
    r.out.slice(0, 400));
}
{ // 3 idempotent
  const pids = NAMES.map((n) => pidOf(pf(n)));
  const r = await runAsync(['restore', state, '--by', 'controller']);
  const res = JSON.parse(readFileSync(join(state, 'result.json'), 'utf8'));
  check('3 IDEMPOTENT: a second restore finds everything as recorded, restarts NOTHING (the same six process ids), and still verifies',
    r.code === 0 && res.ok && res.steps.some((x) => x.includes('left as they were: 6; restarted on the recorded build and settings: 0')) && NAMES.every((n, i) => pidOf(pf(n)) === pids[i]), r.out.slice(0, 300));
}
{ // 4 controller death: the watchdog does it
  await swap();
  rmSync(join(state, 'result.json'), { force: true });
  const armed = run(['arm', state, '2']);
  const wd = pidOf(join(state, 'watchdog.pid'));
  const again = run(['arm', state, '2']);                           // a second watchdog for the same run is refused
  // the controller "dies" here: nothing else calls restore
  for (let i = 0; i < 60 && !existsSync(join(state, 'result.json')); i++) await sleep(200);
  await sleep(200);
  const res = existsSync(join(state, 'result.json')) ? JSON.parse(readFileSync(join(state, 'result.json'), 'utf8')) : null;
  check('4 CONTROLLER DEATH: the watchdog, armed for 2 s and left alone, restores all six relays on its own, verifies, and writes what it did (by watchdog)',
    armed.code === 0 && again.code === 1 && alive(wd) === false && res?.ok === true && res.by === 'watchdog' && res.runId === snap.runId && asRecorded() && count('build-under-test') === 0 && !existsSync(join(state, 'control.json')), JSON.stringify(res)?.slice(0, 300));
}
{ // 5 two cleanups at once
  await swap();
  rmSync(join(state, 'result.json'), { force: true });
  const [a, b] = await Promise.all([runAsync(['restore', state, '--by', 'controller']), runAsync(['restore', state, '--by', 'watchdog'])]);
  await sleep(200);
  const livingOrig = allIn('build-original').length;
  const livingTest = allIn('build-under-test').length;
  check('5 TWO CLEANUPS AT ONCE: both end successfully; exactly SIX original processes are alive and none of the build under test (no relay was started twice); one cleanup did the work and the other either waited for it or found nothing left to do',
    a.code === 0 && b.code === 0 && livingOrig === 6 && livingTest === 0 && asRecorded() && (a.out + b.out).includes('restarted on the recorded build and settings: 6'), JSON.stringify({ a: a.out.slice(0, 160), b: b.out.slice(0, 160), livingOrig, livingTest }));
}
{ // 6 a failed verification is a failure, and the watchdog stays armed
  await swap();
  healthy = false;
  run(['arm', state, '600']);
  const wd = pidOf(join(state, 'watchdog.pid'));
  const r = await runAsync(['restore', state, '--by', 'controller']);
  const res = JSON.parse(readFileSync(join(state, 'result.json'), 'utf8'));
  const d = run(['disarm', state]);
  const armedStill = alive(wd);
  healthy = true;
  const r2 = await runAsync(['restore', state, '--by', 'controller']);
  const d2 = run(['disarm', state]);
  check('6 A FAILED VERIFICATION IS A FAILURE: with the health check answering 500 the restore exits 1 and result.json says ok false, though the six relays are back; disarm REFUSES and the watchdog stays armed. With the health check good again the restore verifies and disarm stops the watchdog',
    r.code === 1 && res.ok === false && res.steps.some((x) => x.includes('NOT 200')) && d.code === 1 && armedStill === true && r2.code === 0 && d2.code === 0 && alive(wd) === false && !existsSync(join(state, 'watchdog.pid')),
    JSON.stringify({ r: r.code, ok: res.ok, d: d.out.slice(0, 80), armedStill, r2: r2.code, d2: d2.code }));
}
{ // 7 the environment of whoever runs the restore does not reach the relays
  await swap();
  const r = await runAsync(['restore', state, '--by', 'controller'], { CUTOVER: '0', RELAY_TUI: '1', MERGE_IDLE_MS: '5', TWO_ROOTS_FAULT_PRELOAD: '1', TWO_ROOTS_FAULT_CONTROL: join(state, 'control.json') });
  const envs = NAMES.map((n) => execFileSync('ps', ['eww', '-o', 'command=', '-p', String(pidOf(pf(n)))], { encoding: 'utf8' }));
  check('7 THE RESTORER\'S OWN ENVIRONMENT DOES NOT LEAK (Orion 4f8d642b): run with CUTOVER=0, another setting the originals never had, and the fault-switch preload variables set, the restore starts six relays that carry the RECORDED settings only: CUTOVER=1, no MERGE_IDLE_MS, no TWO_ROOTS_FAULT variable. It verifies',
    r.code === 0 && asRecorded() && envs.every((e) => e.includes(' CUTOVER=1') && !e.includes('CUTOVER=0') && !e.includes('MERGE_IDLE_MS') && !e.includes('TWO_ROOTS_FAULT') && e.includes(' RELAY_TUI=0')), r.out.slice(0, 300));
}
{ // 8 a number in a pid file is not an identity
  await swap();
  const bystander = spawn('node', ['-e', 'setInterval(()=>{},1000)', 'not-a-relay'], { detached: true, stdio: 'ignore' }); bystander.unref(); track(bystander.pid);
  const bystander2 = spawn('node', ['-e', 'setInterval(()=>{},1000)', 'not-a-probe', currentRun()], { detached: true, stdio: 'ignore' }); bystander2.unref(); track(bystander2.pid);
  const lost = pidOf(pf(NAMES[0]));                                  // the relay under test in slot 1, which the run REGISTERED
  writeFileSync(pf(NAMES[0]), String(bystander.pid));                // its pid file now names a process that is not a relay
  writeFileSync(join(state, 'probes', 'reader.pid'), String(bystander2.pid));   // a probe pid file the manifest never heard of (even carrying the run id)
  const r = await runAsync(['restore', state, '--by', 'controller']);
  const res = JSON.parse(readFileSync(join(state, 'result.json'), 'utf8'));
  const spared = alive(bystander.pid) && alive(bystander2.pid);
  check('8 A NUMBER IN A PID FILE IS NOT AN IDENTITY: a relay pid file and a probe pid file each name a process the run\'s manifest does not. Neither is signalled (both still alive) and the restore says so twice. The relay under test that the pid file no longer names is still FOUND, by the manifest (its pid and its start time), and stopped; six recorded relays are back and the restore verifies',
    spared && r.code === 0 && res.ok === true && res.steps.filter((x2) => x2.includes('NOT signalled')).length === 2 && !alive(lost) && asRecorded() && count('build-original') === 6,
    JSON.stringify({ spared, ok: res.ok, lostAlive: alive(lost), steps: res.steps }));
  for (const b of [bystander.pid, bystander2.pid]) { try { process.kill(b, 'SIGKILL'); } catch { /* */ } }
}
{ // 8b an UNRELATED relay in the same directory (what a reused pid could be)
  await swap();
  const mine = pidOf(pf(NAMES[1]));
  // somebody else's relay: the same entry point, the SAME directory under test, never registered with this run
  const out = openSync(join(run1, 'stranger.log'), 'a');
  const stranger = spawn('node', ['src/index.js'], { cwd: test, env: { ...process.env, CUTOVER: '1' }, detached: true, stdio: ['ignore', out, out] }); stranger.unref(); track(stranger.pid);
  await sleep(200);
  writeFileSync(pf(NAMES[1]), String(stranger.pid));                 // and slot 2's pid file names it, as a reused pid would
  const reg = run(['register', state, NAMES[2], String(mine)]);      // one process cannot be registered as two slots
  const r = await runAsync(['restore', state, '--by', 'controller']);
  const res = JSON.parse(readFileSync(join(state, 'result.json'), 'utf8'));
  const strangerAlive = alive(stranger.pid);
  try { process.kill(stranger.pid, 'SIGKILL'); } catch { /* */ }
  await sleep(200);
  const r2 = await runAsync(['restore', state, '--by', 'controller']);
  const pids = NAMES.map((n) => pidOf(pf(n)));
  check('8b AN UNRELATED RELAY IN THE SAME DIRECTORY (Aster 79a3dc45): a process running the relay entry point from the build-under-test directory, which this run never registered, is named by a slot\'s pid file. Directory and command match; the manifest does not. It is NOT signalled. The slot\'s real relay under test is stopped by its manifest identity. Because a relay of the build under test is still running, the restore FAILS and says so. A process cannot be registered as two slots. With the stranger gone the next restore verifies: six different processes, one per slot, none of the build under test',
    reg.code === 1 && strangerAlive && !alive(mine) && r.code === 1 && res.ok === false && res.steps.some((x2) => x2.includes('NOT signalled')) && res.steps.some((x2) => x2.includes('still running')) && r2.code === 0 && asRecorded() && new Set(pids).size === 6 && count('build-under-test') === 0 && allIn('build-under-test').length === 0,
    JSON.stringify({ reg: reg.code, strangerAlive, mineAlive: alive(mine), r: r.code, steps: res.steps, r2: r2.code }));
}
{ // 9 a result belongs to one record
  const before = JSON.parse(readFileSync(join(state, 'result.json'), 'utf8'));           // a VERIFIED result of the first record
  const s2 = run(SNAP);                                              // a new record in the same directory
  const snap2 = JSON.parse(readFileSync(join(state, 'snapshot.json'), 'utf8'));
  const moved = !existsSync(join(state, 'result.json'));
  const a = run(['arm', state, '600']);
  const wd = pidOf(join(state, 'watchdog.pid'));
  const d1 = run(['disarm', state]);                                 // nothing restored under this record yet
  writeFileSync(join(state, 'result.json'), JSON.stringify(before)); // the OLD verified result put back by hand
  const d2 = run(['disarm', state]);
  const s3 = run(SNAP);                                              // and a third record while that watchdog is armed
  const stillArmed = alive(wd);
  const r = await runAsync(['restore', state, '--by', 'controller']);
  const d3 = run(['disarm', state]);
  check('9 A RESULT BELONGS TO ONE RECORD: a new snapshot takes a new run id and moves the earlier result aside; disarm refuses with no result, and refuses the earlier record\'s VERIFIED result put back by hand (another run); a further snapshot is refused while this watchdog is armed. Only a restore under this record lets disarm stop the watchdog, and it is seen to exit',
    before.ok === true && s2.code === 0 && snap2.runId !== snap.runId && moved && a.code === 0 && d1.code === 1 && d2.code === 1 && d2.out.includes('another run') && s3.code === 1 && stillArmed && r.code === 0 && d3.code === 0 && alive(wd) === false,
    JSON.stringify({ s2: s2.code, moved, a: a.code, d1: d1.code, d2: d2.out.slice(0, 70), s3: s3.code, stillArmed, r: r.code, d3: d3.code }));
}
// clean up everything this test started
server.close();
for (const p of [...everStarted, ...allIn('build-original'), ...allIn('build-under-test')]) if (alive(p)) { try { process.kill(p, 'SIGKILL'); } catch { /* */ } }
for (const n of NAMES) { const pid = pidOf(pf(n)); if (alive(pid)) { try { process.kill(pid, 'SIGKILL'); } catch { /* */ } } }
rmSync(root, { recursive: true, force: true });
console.log(`\ntest-rollback: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
