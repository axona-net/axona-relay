// two-roots-measure / loopback-candidates.mjs
// The three real-WebRTC suites bind their test peers to 127.0.0.1 (both reviewers, 22:12Z 2026-12-27). A bind that is
// ignored would put the peers back on the machine's LAN address, where about 1 first connection in 76 never opens. So
// the suites do not take the bind on trust: every local candidate the kernel's mesh logs must be host / udp / 127.0.0.1,
// at every end, and every end must have gathered at least one. Anything else FAILS the suite. No address but 127.0.0.1
// is ever printed: another address is named by its kind.
import { addressKind } from './bare-connect-run.mjs';

/** A log sink for MeshManager({ log }): keeps the context of every 'ice-candidate-local' row under the end's name. */
export function candidateSink(byEnd, name) {
  if (!Array.isArray(byEnd[name])) byEnd[name] = [];
  return (ev, ctx) => { if (ev === 'ice-candidate-local') byEnd[name].push({ type: ctx?.type ?? null, proto: ctx?.proto ?? null, addr: ctx?.addr ?? null }); };
}

/** byEnd: { name: [{ type, proto, addr }] } -> { ok, ends, candidates, problems }. */
export function loopbackVerdict(byEnd, expectEnds = 2) {
  const problems = [], names = Object.keys(byEnd ?? {}); let candidates = 0;
  if (names.length < expectEnds) problems.push(`${names.length} end(s) were watched, ${expectEnds} expected`);
  for (const n of names) {
    const rows = byEnd[n];
    if (!Array.isArray(rows) || rows.length === 0) { problems.push(`end ${n} gathered no candidate`); continue; }
    for (const c of rows) {
      candidates++;
      const proto = String(c?.proto ?? '').toLowerCase();
      if (c?.type !== 'host' || proto !== 'udp' || c?.addr !== '127.0.0.1') problems.push(`end ${n} fell back to a non-loopback candidate: ${c?.type ?? 'no type'}/${proto || 'no protocol'}/${c?.addr === '127.0.0.1' ? 'loopback' : (c?.addr ? addressKind(c.addr) : 'no address')}`);
    }
  }
  return { ok: problems.length === 0, ends: names.length, candidates, problems };
}
