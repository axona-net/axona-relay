// two-roots-measure / test-loopback-candidates.mjs
// loopback-candidates.mjs on fakes.
import { candidateSink, loopbackVerdict } from './loopback-candidates.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, LO = { type: 'host', proto: 'udp', addr: '127.0.0.1' };
console.log('test-loopback-candidates: the bind is checked, not trusted (fakes)');
{
  const by = {}; const a = candidateSink(by, 'a'), b = candidateSink(by, 'b');
  a('initiate', {}); a('ice-candidate-local', { peerId: 'b', ...LO, port: 5 }); b('ice-candidate-local', { peerId: 'a', type: 'host', proto: 'UDP', addr: '127.0.0.1', port: 6 }); b('dc-open', {});
  const v = loopbackVerdict(by);
  check('1 TWO ENDS, ONE LOOPBACK CANDIDATE EACH, IS CLEAN: only the candidate rows are kept, the port is not, and the protocol is read without regard to case',
    v.ok === true && v.ends === 2 && v.candidates === 2 && J(by.a) === J([LO]), J([v, by]));
}
{
  const lan = loopbackVerdict({ a: [LO], b: [LO, { type: 'host', proto: 'udp', addr: '10.1.2.3' }] });
  const srflx = loopbackVerdict({ a: [{ type: 'srflx', proto: 'udp', addr: '127.0.0.1' }], b: [LO] }), tcp = loopbackVerdict({ a: [{ ...LO, proto: 'tcp' }], b: [LO] });
  const v6 = loopbackVerdict({ a: [{ type: 'host', proto: 'udp', addr: '::1' }], b: [LO] }), mdns = loopbackVerdict({ a: [{ type: 'host', proto: 'udp', addr: 'abc.local' }], b: [LO] });
  const all = [lan, srflx, tcp, v6, mdns];
  check('2 ANY OTHER CANDIDATE AT EITHER END FAILS, NAMED BY KIND AND NEVER BY ADDRESS: a second candidate on a private address beside a loopback one, a server-reflexive one, a tcp one, the v6 loopback and an mdns name each fail and name the end; the private address is not printed',
    all.every((v) => v.ok === false && v.problems.length === 1 && /fell back/.test(v.problems[0])) && /end b/.test(lan.problems[0]) && /private/.test(lan.problems[0]) && !/10\.1\.2\.3/.test(J(lan)) && /srflx/.test(srflx.problems[0]) && /tcp/.test(tcp.problems[0]) && /mdns/.test(mdns.problems[0]),
    J(all.map((v) => v.problems)));
}
{
  const none = loopbackVerdict({ a: [LO], b: [] }), one = loopbackVerdict({ a: [LO] }), empty = loopbackVerdict({}), nothing = loopbackVerdict(null), blank = loopbackVerdict({ a: [LO], b: [{}] });
  check('3 NOTHING SEEN IS NOT CLEAN: an end that gathered no candidate, one end where two were expected, no end at all, and a candidate row with no type or address each fail',
    [none, one, empty, nothing, blank].every((v) => v.ok === false) && /end b gathered no candidate/.test(none.problems[0]) && /1 end\(s\) were watched, 2 expected/.test(one.problems[0]) && /no type/.test(blank.problems[0]),
    J([none, one, empty, nothing, blank].map((v) => v.problems)));
}
console.log(`\ntest-loopback-candidates: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
