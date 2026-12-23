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
const runAsync = (args) => new Promise((res) => { const c = spawn(process.execPath, [RB, ...args], { env: { ...process.env, TWO_ROOTS_SETTLE_MS: '300' } }); let out = ''; c.stdout.on('data', (d) => { out += d; }); c.on('close', (code) => res({ code, out })); });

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
writeFileSync(join(state, 'snapshot.json'), JSON.stringify({ control: join(state, 'control.json'), probes: join(state, 'probes'), verify: { urls: [url], commands: [`test -f "${join(state, 'snapshot.json')}"`] } }));
const s = run(['snapshot', state, ...NAMES.map((n) => `${n}=${pf(n)}`)]);
const snap = JSON.parse(readFileSync(join(state, 'snapshot.json'), 'utf8'));
check('1 SNAPSHOT records six relays: directory, command, git commit and the allowlisted settings. A variable outside the allowlist (a token) is in no part of the file',
  s.code === 0 && snap.relays.length === 6 && snap.relays.every((r) => r.cwd.endsWith('build-original') && r.command === 'node src/index.js' && /^[0-9a-f]{40}$/.test(r.commit) && r.env.CUTOVER === '1' && r.env.RELAY_TUI === '0') && !readFileSync(join(state, 'snapshot.json'), 'utf8').includes('do-not-store-me') && !readFileSync(join(state, 'snapshot.json'), 'utf8').includes('TOKEN'),
  s.out.slice(0, 200));

// The "run": relays swapped to the build under test, the fault switch on, a probe running.
const swap = async () => { for (const n of NAMES) { const old = pidOf(pf(n)); try { process.kill(old, 'SIGKILL'); } catch { /* */ } track(startDummy(n, test, { CUTOVER: '1', RELAY_TUI: '0', BRIDGE_URL: 'wss://sandbox.invalid', TWO_ROOTS_SANDBOX_GROUP: n.slice(6, 8), TWO_ROOTS_SANDBOX_FAULT: '1' })); } writeFileSync(join(state, 'control.json'), '{"enabled":true}'); const p = spawn('node', ['-e', 'setInterval(()=>{},1000)'], { detached: true, stdio: 'ignore' }); p.unref(); track(p.pid); writeFileSync(join(state, 'probes', 'publisher.pid'), String(p.pid)); await sleep(300); return p.pid; };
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
  run(['arm', state, '2']);
  const wd = pidOf(join(state, 'watchdog.pid'));
  // the controller "dies" here: nothing else calls restore
  for (let i = 0; i < 60 && !existsSync(join(state, 'result.json')); i++) await sleep(200);
  await sleep(200);
  const res = existsSync(join(state, 'result.json')) ? JSON.parse(readFileSync(join(state, 'result.json'), 'utf8')) : null;
  check('4 CONTROLLER DEATH: the watchdog, armed for 2 s and left alone, restores all six relays on its own, verifies, and writes what it did (by watchdog)',
    alive(wd) === false && res?.ok === true && res.by === 'watchdog' && asRecorded() && count('build-under-test') === 0 && !existsSync(join(state, 'control.json')), JSON.stringify(res)?.slice(0, 300));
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
// clean up everything this test started
server.close();
for (const p of [...everStarted, ...allIn('build-original'), ...allIn('build-under-test')]) if (alive(p)) { try { process.kill(p, 'SIGKILL'); } catch { /* */ } }
for (const n of NAMES) { const pid = pidOf(pf(n)); if (alive(pid)) { try { process.kill(pid, 'SIGKILL'); } catch { /* */ } } }
rmSync(root, { recursive: true, force: true });
console.log(`\ntest-rollback: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
