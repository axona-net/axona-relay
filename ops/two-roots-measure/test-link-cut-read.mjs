// two-roots-measure / test-link-cut-read.mjs
// What link-cut-control.mjs REPORTS about the control file it read (Aster 5018f8ce R2). No kernel, no transport: only the read.
import { mkdtempSync, writeFileSync, rmSync, utimesSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createLinkCutControl } from './link-cut-control.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const dir = mkdtempSync(join(tmpdir(), 'link-cut-read-')), path = join(dir, 'link-control.json');
let mt = 1_700_000_000; const seen = [];
const ctl = createLinkCutControl({ controlPath: path, logPath: null, now: () => 42, onControl: (a) => seen.push(a) });
const put = (text) => { writeFileSync(path, text); mt += 2; utimesSync(path, mt, mt); ctl.refresh(); return ctl.status(); };
const H = (c) => c.repeat(33), sha = (t) => createHash('sha256').update(t).digest('hex');
console.log('test-link-cut-read: what the link cut says it read');

ctl.refresh(); const none = ctl.status();
check('1 NO FILE IS "MISSING", AND CUTS NOTHING: with no control file the report says read missing, mtime -1, no digest, 0 cut nodes. It is acknowledged as a read, and it is not a valid read',
  none.control?.read === 'missing' && none.control.mtime === -1 && none.control.digest === null && none.cutNodes === 0 && none.control.path === path && seen.length === 1 && seen[0].control.read === 'missing', JSON.stringify(none));

const offText = JSON.stringify({ enabled: false, cutNodes: [], runId: 'r'.repeat(24), challenge: 'ch-7' }); const off = put(offText);
check('2 A DISABLED CONTROL IS "VALID" AND ECHOES ITS RUN AND CHALLENGE: enabled false, 0 cut nodes, a file time above zero, the run id and the challenge as written, and the sha256 of the text',
  off.control.read === 'valid' && off.control.enabled === false && off.control.cutNodes === 0 && off.control.mtime > 0 && off.control.runId === 'r'.repeat(24) && off.control.challenge === 'ch-7' && off.control.digest === sha(offText) && off.cutNodes === 0, JSON.stringify(off.control));

const again = put(JSON.stringify({ enabled: false, cutNodes: [], runId: 'r'.repeat(24), challenge: 'ch-8' }));
check('3 A NEW CHALLENGE IS A NEW READ: the same disabled control rewritten with another challenge is reported with that challenge and another digest', again.control.challenge === 'ch-8' && again.control.digest !== off.control.digest && again.control.read === 'valid', JSON.stringify(again.control));

const on = put(JSON.stringify({ enabled: true, cutNodes: [H('a1'), H('b2'), H('c3')] }));
check('4 AN ENABLED CONTROL IS "VALID" AND COUNTS ITS NODES: three 66-hex ids are three cut nodes, enabled true', on.control.read === 'valid' && on.control.enabled === true && on.control.cutNodes === 3 && on.cutNodes === 3, JSON.stringify(on.control));

const bad = put('{ "enabled": true, "cutNodes": ['), half = put(JSON.stringify({ enabled: true, cutNodes: [H('a1'), 'a1a1'] })), noFlag = put(JSON.stringify({ cutNodes: [] })), arr = put('[]');
check('5 ANYTHING ELSE IS "INVALID" AND CUTS NOTHING: text that does not parse, an enabled list with ONE entry that is not a 66-hex id, an object with no boolean `enabled`, and an array. Each reports read invalid with 0 cut nodes, and the three nodes cut by the control before it are no longer wanted',
  [bad, half, noFlag, arr].every((x) => x.control.read === 'invalid' && x.control.cutNodes === 0 && x.cutNodes === 0 && x.control.enabled === null) && half.control.digest !== null, JSON.stringify([bad.control, half.control, noFlag.control, arr.control]));

rmSync(path); ctl.refresh(); const gone = ctl.status();
check('6 A REMOVED FILE IS "MISSING" AGAIN', gone.control.read === 'missing' && gone.control.mtime === -1 && gone.cutNodes === 0, JSON.stringify(gone.control));

ctl.stop(); rmSync(dir, { recursive: true, force: true });
console.log(`\ntest-link-cut-read: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
