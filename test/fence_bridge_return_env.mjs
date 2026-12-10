#!/usr/bin/env node
// fence_bridge_return_env — 0.208.0. The relay's settings for the periodic
// bridge return (kernel 4.163.0; axona-docs Bridge-Return v0.4).
//
//   A. ON BY DEFAULT: with no setting the relay returns to the bridge it
//      entered through. RELAY_BRIDGE_RETURN=0 turns it off.
//   B. SEEDS: a comma list of ws(s) addresses, trimmed and de-duplicated. A
//      seed that is not an address REFUSES TO START.
//   C. THE PERIOD: an integer of at least 10 s, or a refusal.
//   D. The option reaches the peer: a relay built with seeds is armed, its
//      fill stops two short, and the health dump carries the counters.
//   E. The return session's log names reach the info log.
import { bridgeReturnFromEnv, MESH_INFO_EVENTS, createRelay } from '../src/relay.js';
import { buildHealthDump } from '../src/healthdump.js';
import { createEphemeralIdentity } from '../src/identity.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const throws = (fn) => { try { fn(); return false; } catch { return true; } };
const A = 'wss://first.example', B = 'wss://other.example';

console.log('fence_bridge_return_env');
{
  const d = bridgeReturnFromEnv({}, A);
  check('A1 no setting: on, returning to the bridge the relay entered through', d !== null && d.seeds.length === 0 && d.firstBridgeUrl === A, JSON.stringify(d));
  check('A2 RELAY_BRIDGE_RETURN=0 turns it off', bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN: '0', RELAY_BRIDGE_RETURN_SEEDS: B }, A) === null);
  check('A3 no seed and no bridge address: nothing to arm', bridgeReturnFromEnv({}, null) === null);
  const s = bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_SEEDS: ` ${A} , ${B},${B}, ` }, A);
  check('B1 seeds are trimmed and de-duplicated', JSON.stringify(s.seeds) === JSON.stringify([A, B]) && s.firstBridgeUrl === A, JSON.stringify(s));
  check('B2 a seed that is not an address refuses to start', throws(() => bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_SEEDS: `${B},https://x` }, A)) && throws(() => bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_SEEDS: 'bridge.example' }, A)));
  check('C1 the period is read', bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_PERIOD_MS: '60000' }, A).periodMs === 60000 && bridgeReturnFromEnv({}, A).periodMs === undefined);
  check('C2 a period below 10 s or not an integer refuses to start', throws(() => bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_PERIOD_MS: '9999' }, A)) && throws(() => bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_PERIOD_MS: '20m' }, A)));
  check('E1 the session\'s log names are info events', ['return-session-start', 'return-session-end', 'return-session-dial'].every((e) => MESH_INFO_EVENTS.has(e)));
}
{
  const saved = { ...process.env };
  process.env.RELAY_BRIDGE_RETURN_SEEDS = `${A},${B}`;
  const identity = await createEphemeralIdentity({ lat: 40.7, lng: -74.0 });
  const logs = [];
  const { peer } = createRelay({ bridgeUrl: A, identity, region: { lat: 40.7, lng: -74.0 }, onLog: (l, e, c) => logs.push([e, c]) });
  const st = peer.bridgeReturnStatus();
  check('D1 a relay built with seeds is armed', st !== null && st.armed === true && st.plan.seeds === 2 && st.plan.firstBridgeUrl === A, JSON.stringify(st?.plan));
  check('D2 its fill stops two short of the cap', st.fillCap === peer._capM() - 2, `${st.fillCap} of ${peer._capM()}`);
  check('D3 the configuration is logged once, without the addresses', logs.filter(([e]) => e === 'bridge-return-config').length === 1 && !JSON.stringify(logs.find(([e]) => e === 'bridge-return-config')[1]).includes('example'));
  const dump = buildHealthDump({}, { bridgeReturn: st });
  check('D4 the health dump carries the counters', dump.bridgeReturn && dump.bridgeReturn.armed === true && dump.bridgeReturn.sessions === 0 && dump.bridgeReturn.fillCap === st.fillCap, JSON.stringify(dump.bridgeReturn));
  check('D5 with no status the health dump prints null', buildHealthDump({}, {}).bridgeReturn === null && buildHealthDump({}).bridgeReturn === null);
  process.env.RELAY_BRIDGE_RETURN = '0';
  const off = createRelay({ bridgeUrl: A, identity, region: { lat: 40.7, lng: -74.0 }, onLog: () => {} });
  check('D6 switched off, the peer has no return and the fill\'s ceiling is the cap', off.peer.bridgeReturnStatus() === null && off.peer._fillCap() === off.peer._capM());
  for (const k of Object.keys(process.env)) if (!(k in saved)) delete process.env[k];
  Object.assign(process.env, saved);
}
{
  // 0.211.0 the standing bridge's setting
  const k = bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_KEEP: '3' }, A);
  check('E1 RELAY_BRIDGE_RETURN_KEEP sets keepOneIn', k && k.keepOneIn === 3);
  check('E2 unset, the kernel default rules (no keepOneIn passed)', !('keepOneIn' in bridgeReturnFromEnv({}, A)));
  check('E3 0 is accepted (no relay keeps a bridge)', bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_KEEP: '0' }, A).keepOneIn === 0);
  let threw = 0; for (const bad of ['-1', 'six', '5000', '1.5']) { try { bridgeReturnFromEnv({ RELAY_BRIDGE_RETURN_KEEP: bad }, A); } catch { threw++; } }
  check('E4 a malformed value refuses the start', threw === 4, String(threw));
  const d = buildHealthDump({}, { bridgeReturn: { armed: true, running: false, keepOneIn: 6, standing: 1, stats: { sessions: 2, outcomes: {} } } });
  check('E5 the health dump carries keepOneIn and the standing count', d.bridgeReturn.keepOneIn === 6 && d.bridgeReturn.standing === 1);
  check('E6 0.216.0: no early field on an older kernel', d.bridgeReturn.early === null);
  const d2 = buildHealthDump({}, { bridgeReturn: { armed: true, stats: { sessions: 1, outcomes: {} }, early: { minMs: 30000, spreadMs: 600000, cooldownMs: 600000, pending: true, lost: 2, scheduled: 1, ran: 0, coalesced: 1, cooledDown: 0, regularSooner: 0 } } });
  const e = d2.bridgeReturn.early;
  check('E7 0.216.0: the dump carries the early return\'s counters', e && e.pending === true && e.lost === 2 && e.scheduled === 1 && e.ran === 0 && e.coalesced === 1 && e.cooledDown === 0 && e.regularSooner === 0, JSON.stringify(e));
}
console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
