// two-roots-measure / link-cut-control.mjs
// =====================================================================
// THE LINK CUT AS A RELAY CAN TAKE IT: from a control file, by NODE ID.
//
// Why by node id. A relay knows a peer under two names. On the bridge path
// its mesh id is the bridge's CONNECTION HANDLE (c17, ...), which changes
// every time that peer reconnects to the bridge. On the relayed path a
// signal arrives under the peer's NODE ID hex. A cut that names a handle
// is over the moment the peer reconnects. So the control names node ids,
// and this module keeps the cut on whatever handle that node holds:
//   - at every poll it resolves each cut node to its current mesh id and
//     cuts both names;
//   - when the transport BINDS a mesh id to a node id (authentication), it
//     looks again at once, so a cut node that dialled in under a new handle
//     is closed at the bind and that handle is cut too.
// Between the dial and the bind a channel to a cut node CAN be open. It
// carries no kernel frame before the bind; the row for it says `via: bind`.
//
// How it reaches the mesh. The relay's MeshManager is private to its
// transport, so this wraps WebRTCTransport.prototype.start (which is handed
// the mesh) and .bindPeer. It is inert with no control file. It never
// touches the routing table: the kernel drops a peer whose channel closed.
//
// CONTROL (JSON at TWO_ROOTS_LINK_CONTROL): { "enabled": true, "cutNodes": ["<66-hex node id>", ...] }
// Missing, unreadable or enabled:false means NOTHING is cut. RELEASE dials nothing.
// "Nothing is cut" is the fail-safe. It is NOT a statement that a control was read. Every read reports what it found:
//   control: { read: 'missing' | 'invalid' | 'valid', enabled, cutNodes, mtime, runId, challenge, path, digest }
// 'valid' needs a JSON object with a boolean `enabled` and, when enabled, a list in which EVERY entry is a 66-hex node id.
// A list with one malformed entry is 'invalid' and cuts nothing. `runId` and `challenge` are echoed from the file, so a
// preflight that writes a fresh challenge can tell this read from an older one. `digest` is the sha256 of the file's text.
// =====================================================================
import { readFileSync, statSync, appendFileSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { installLinkCut } from './link-cut.mjs';

export function createLinkCutControl({ controlPath = process.env.TWO_ROOTS_LINK_CONTROL || null, logPath = process.env.TWO_ROOTS_LINK_LOG || null, now = () => Date.now(), pollMs = 250, onControl = null, runId = process.env.TWO_ROOTS_RUN_ID || null, slot = process.env.TWO_ROOTS_SLOT || null } = {}) {
  const st = { want: new Set(), mtime: -2, pairs: [], rows: [], timer: null };
  // a row names its run and its relay's slot when the process was started with them (run-files.mjs readEvidence binds on both)
  const row = (r) => { const o = { at: now(), ...(runId ? { runId } : {}), ...(slot ? { relay: slot } : {}), ...r }; st.rows.push(o); if (st.rows.length > 5000) st.rows.shift(); if (logPath) { try { appendFileSync(logPath, JSON.stringify(o) + '\n'); } catch { /* evidence only */ } } };
  const short = (h) => String(h).slice(0, 10);
  function readControl() {
    let m = -1, want = new Set();
    const ctl = { read: 'missing', enabled: null, cutNodes: 0, mtime: -1, runId: null, challenge: null, path: controlPath, digest: null };
    try { m = statSync(controlPath).mtimeMs; } catch { m = -1; }
    if (m === st.mtime) return false;
    st.mtime = m;
    if (m !== -1) {
      ctl.mtime = m; ctl.read = 'invalid';
      try {
        const text = readFileSync(controlPath, 'utf8'); ctl.digest = createHash('sha256').update(text).digest('hex');
        const c = JSON.parse(text), list = c?.cutNodes, okList = Array.isArray(list) && list.every((h) => typeof h === 'string' && /^[0-9a-f]{66}$/.test(h));
        if (c && typeof c === 'object' && !Array.isArray(c) && typeof c.enabled === 'boolean' && (c.enabled ? okList : (list === undefined || okList))) {
          ctl.read = 'valid'; ctl.enabled = c.enabled; ctl.runId = typeof c.runId === 'string' ? c.runId : null; ctl.challenge = typeof c.challenge === 'string' ? c.challenge : null;
          if (c.enabled) want = new Set(list);
        }
      } catch { want = new Set(); }
    }
    ctl.cutNodes = want.size;
    st.want = want; st.control = ctl; row({ action: 'control', cutNodes: want.size, read: ctl.read });
    st.ackAt = now(); st.ackMtime = m;                                  // the acknowledgement: THIS control file, read at THIS time
    if (onControl) { try { onControl({ ackAt: st.ackAt, controlMtime: m, cutNodes: want.size, meshes: st.pairs.length, control: ctl }); } catch { /* evidence only */ } }
    return true;
  }
  function enforce(pair, via) {
    for (const hex of st.want) {
      if (hex === pair.selfHex) continue;
      let meshId = null; try { meshId = pair.transport._meshIdByNodeId?.get(BigInt('0x' + hex)) ?? null; } catch { meshId = null; }
      const names = pair.cut.get(hex) || new Set();
      const add = [hex, meshId].filter((x) => x && !names.has(x));
      if (add.length) { const r = pair.lc.cut(add); for (const x of add) names.add(x); pair.cut.set(hex, names); row({ action: 'cut', self: short(pair.selfHex), node: short(hex), names: add.map(short), closed: r?.closed ?? r ?? null, via }); }
    }
    for (const [hex, names] of [...pair.cut]) if (!st.want.has(hex)) { pair.lc.release([...names]); pair.cut.delete(hex); row({ action: 'release', self: short(pair.selfHex), node: short(hex), names: [...names].map(short) }); }
  }
  const refresh = (via = 'poll') => { if (controlPath) readControl(); for (const p of st.pairs) enforce(p, via); };
  /** Wrap the transport class the relay uses. Returns false when it has no start or bindPeer to wrap. */
  function attach(WebRTCTransport) {
    const proto = WebRTCTransport?.prototype;
    if (typeof proto?.start !== 'function' || typeof proto?.bindPeer !== 'function') return false;
    const origStart = proto.start, origBind = proto.bindPeer;
    proto.start = function (nodeId, mesh, ...rest) {
      const out = origStart.call(this, nodeId, mesh, ...rest);
      try { if (mesh && !st.pairs.some((p) => p.mesh === mesh)) { const pair = { transport: this, mesh, selfHex: BigInt(nodeId).toString(16).padStart(66, '0'), lc: installLinkCut(mesh, { now, onRow: (r) => row({ action: 'door', self: short(BigInt(nodeId).toString(16).padStart(66, '0')), what: r.action, peer: r.peer, via: r.via ?? null, kind: r.kind ?? null }) }), cut: new Map() }; st.pairs.push(pair); row({ action: 'attached', self: short(pair.selfHex) }); enforce(pair, 'start'); } } catch (e) { row({ action: 'attach-failed', why: String(e?.message || e) }); }
      return out;
    };
    proto.bindPeer = function (...a) { const out = origBind.apply(this, a); try { const p = st.pairs.find((x) => x.transport === this); if (p) enforce(p, 'bind'); } catch { /* evidence only */ } return out; };
    st.restore = () => { proto.start = origStart; proto.bindPeer = origBind; };
    return true;
  }
  return {
    attach, refresh,
    start() { if (!st.timer) { st.timer = setInterval(() => refresh('poll'), pollMs); st.timer.unref?.(); } },
    stop() { if (st.timer) clearInterval(st.timer); st.timer = null; for (const p of st.pairs) { try { p.lc.uninstall(); } catch { /* */ } } st.pairs.length = 0; st.restore?.(); },
    rows: () => st.rows.slice(), meshes: () => st.pairs.length,
    status: () => ({ meshes: st.pairs.length, ackAt: st.ackAt ?? null, controlMtime: st.ackMtime ?? null, control: st.control ?? null, cutNodes: st.want.size, cutNames: st.pairs.map((p) => [...p.cut.values()].reduce((n, s) => n + s.size, 0)) }),
  };
}

// PRELOAD (node --import): only with TWO_ROOTS_LINK_PRELOAD=1 and a control path. Never stops a relay
// from starting and never fails in silence: what happened is written to TWO_ROOTS_LINK_STATUS and stderr.
if (process.env.TWO_ROOTS_LINK_CONTROL && process.env.TWO_ROOTS_LINK_PRELOAD === '1') {
  const { existsSync } = await import('node:fs'); const { pathToFileURL } = await import('node:url'); const { join } = await import('node:path'); const { execFileSync } = await import('node:child_process');
  const ident = (() => { let startedAt = null; try { startedAt = execFileSync('ps', ['-o', 'lstart=', '-p', String(process.pid)], { encoding: 'utf8' }).trim() || null; } catch { startedAt = null; } return { slot: process.env.TWO_ROOTS_SLOT || null, runId: process.env.TWO_ROOTS_RUN_ID || null, build: process.env.TWO_ROOTS_BUILD || null, startedAt }; })();   // R7: which slot, run, build and process wrote this
  const status = (o) => { const r = { at: Date.now(), pid: process.pid, ...ident, ...o }; if (process.env.TWO_ROOTS_LINK_STATUS) { try { writeFileSync(process.env.TWO_ROOTS_LINK_STATUS, JSON.stringify(r)); } catch { /* evidence only */ } } console.error('[two-roots-link-cut] ' + JSON.stringify(r)); };
  try {
    const candidates = [join(process.cwd(), 'vendor/axona-protocol/src/transport/web/webrtc.js'), join(process.cwd(), 'node_modules/@axona/protocol/src/transport/web/webrtc.js')];
    const file = candidates.find((f) => existsSync(f));
    if (!file) status({ installed: false, why: 'no WebRTCTransport module under the working directory' });
    else {
      let installedRow = null;
      // every control read rewrites the status: acknowledged, when, and on how many meshes
      const mod = await import(pathToFileURL(file).href); const ctl = createLinkCutControl({ onControl: (a) => { if (installedRow) status({ ...installedRow, controlAck: true, ...a }); } });
      if (!ctl.attach(mod.WebRTCTransport)) status({ installed: false, why: 'WebRTCTransport has no start or bindPeer to wrap', module: file.replace(process.cwd(), '.') });
      else { installedRow = { installed: true, module: file.replace(process.cwd(), '.'), controlPath: process.env.TWO_ROOTS_LINK_CONTROL }; status({ ...installedRow, controlAck: false, meshes: 0, note: 'a mesh is attached only when the transport starts; controlAck, ackAt and meshes are rewritten at every control read' }); ctl.start(); globalThis.__twoRootsLinkCut = ctl; }
    }
  } catch (e) { status({ installed: false, why: 'preload error: ' + String(e?.message || e) }); }
}
