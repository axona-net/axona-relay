// two-roots-measure / link-cut.mjs
// =====================================================================
// A TEST-ONLY LINK CUT for one kernel mesh manager (the WebRTC mesh of
// src/transport/web/mesh.js). The frame switch cannot make two roots; a
// cut of CONNECTIONS can. This is that cut, in user space, in the process
// under test, and nowhere else.
//
// While a peer is CUT, this manager:
//   closes its channel to that peer (the manager's own disconnect),
//   does not dial it        (onPeerList / onPeerJoined / _initiateTo / _acceptFrom),
//   does not answer it      (every signal FROM it is dropped unread),
//   sends it no signal      (a signal TO it is dropped).
// On RELEASE it stops doing all four and does nothing else: it does NOT
// dial. Whatever reconnects the two is the kernel's own doing, and a dial
// this module's caller makes afterwards is an ASSISTED redial and must be
// recorded as one.
//
// It does NOT touch the routing table (the synaptome): the caller owns
// that. It is not in the kernel, and it is inert until cut() is called.
// =====================================================================
export function installLinkCut(mesh, { now = () => Date.now(), onRow = null } = {}) {
  const cutSet = new Set(); const rows = [];
  const row = (action, peer, extra = {}) => { const r = { at: now(), action, peer: String(peer).slice(0, 10), ...extra }; rows.push(r); if (rows.length > 5000) rows.shift(); try { onRow?.(r); } catch { /* evidence only */ } };
  const orig = { onSignal: mesh.onSignal, onPeerList: mesh.onPeerList, onPeerJoined: mesh.onPeerJoined, _initiateTo: mesh._initiateTo, _acceptFrom: mesh._acceptFrom, _sendSignal: mesh._sendSignal };
  mesh.onSignal = function (from, payload) { if (cutSet.has(from)) { row('signal-in-dropped', from, { kind: payload?.kind ?? null }); return Promise.resolve(); } return orig.onSignal.call(this, from, payload); };
  mesh._sendSignal = function (to, payload) { if (cutSet.has(to)) { row('signal-out-dropped', to, { kind: payload?.kind ?? null }); return false; } return orig._sendSignal.call(this, to, payload); };
  mesh.onPeerList = function (ids) { const keep = []; for (const id of ids || []) { if (cutSet.has(id)) row('dial-refused', id, { via: 'peer-list' }); else keep.push(id); } return orig.onPeerList.call(this, keep); };
  mesh.onPeerJoined = function (id) { if (cutSet.has(id)) { row('dial-refused', id, { via: 'peer-joined' }); return; } return orig.onPeerJoined.call(this, id); };
  mesh._initiateTo = function (id, opts) { if (cutSet.has(id)) { row('dial-refused', id, { via: 'initiate' }); return Promise.resolve(); } return orig._initiateTo.call(this, id, opts); };
  mesh._acceptFrom = function (id) { if (cutSet.has(id)) { row('dial-refused', id, { via: 'accept' }); return; } return orig._acceptFrom.call(this, id); };
  return {
    /** Cut these peers now. Returns how many open channels were closed. */
    cut(peerIds) { let closed = 0; for (const id of peerIds) { cutSet.add(id); const had = mesh.hasPeer?.(id) || mesh.isConnected?.(id); if (had) { try { mesh.disconnect(id, 'test-link-cut'); closed++; } catch { /* reported below */ } } row('cut', id, { hadChannel: !!had }); } return closed; },
    /** Stop refusing. Dials NOTHING. */
    release(peerIds = [...cutSet]) { for (const id of peerIds) { if (cutSet.delete(id)) row('release', id); } },
    isCut: (id) => cutSet.has(id),
    rows: () => rows.slice(),
    uninstall() { cutSet.clear(); Object.assign(mesh, orig); },
  };
}
