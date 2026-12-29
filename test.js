// End to end checks for server.js, using the WebSocket client built into Node 22.
const { spawn } = require('child_process'); const PORT = 18099, U = 'ws://127.0.0.1:' + PORT; let bad = 0;
const wait = ms => new Promise(r => setTimeout(r, ms)), ok = (n, b) => { console.log((b ? 'PASS  ' : 'FAIL  ') + n); if (!b) bad++; };
function cli() { return new Promise((res, rej) => { const w = new WebSocket(U); w.binaryType = 'arraybuffer'; w.log = []; w.bin = []; w.onmessage = e => typeof e.data === 'string' ? w.log.push(JSON.parse(e.data)) : w.bin.push(Buffer.from(e.data)); w.onopen = () => res(w); w.onerror = rej; w.tx = o => w.send(JSON.stringify(o)); w.onclose = () => w.dead = true; w.get = async t => { for (let i = 0; i < 100; i++) { const m = w.log.find(x => x.t === t); if (m) { w.log.splice(w.log.indexOf(m), 1); return m; } await wait(10); } return null; }; }); }
const pk = (to, s, loose) => { const b = Buffer.alloc(5); b[0] = loose ? 1 : 0; b.writeUInt32LE(to, 1); return Buffer.concat([b, Buffer.from(s)]); };
(async () => {
  const p = spawn(process.execPath, [__dirname + '/server.js'], { env: { ...process.env, PORT, GRACE_MS: 700, MAX_PER_IP: 12 }, stdio: 'inherit' }); await wait(500);
  const h = await cli(); h.tx({ t: 'host', name: 'Vince\u0007', v: '1', diff: 2 }); const H = await h.get('hosted'); ok('host a room', H && H.id === 1 && H.room.length === 5);
  const a = await cli(); a.tx({ t: 'list', v: '1' }); const L = await a.get('rooms'); ok('room is listed, name cleaned', L.list.length === 1 && L.list[0].host === 'Vince' && L.list[0].ok);
  a.tx({ t: 'join', room: H.room, v: '2' }); ok('wrong version refused', /version/.test((await a.get('err')).m));
  a.tx({ t: 'join', room: 'ZZZZZ', v: '1' }); ok('missing room refused', !!(await a.get('err')));
  a.tx({ t: 'join', room: H.room, v: '1', name: 'A' }); const A = await a.get('joined'); ok('join', A.id === 2 && A.peers[0] === 1 && (await h.get('enter')).id === 2);
  const b = await cli(); b.tx({ t: 'join', room: H.room, v: '1' }); const B = await b.get('joined'); h.send(pk(0, 'all')); a.send(pk(B.id, 'only b')); a.send(pk(1, 'loose', true)); await wait(80);
  const f = m => [m[0], m.readUInt32LE(1), m.subarray(5).toString()].join(); ok('broadcast', f(a.bin[0]) === '0,1,all'); ok('direct', b.bin.map(f).join('|') === '0,1,all|0,2,only b'); ok('loose packet', f(h.bin[0]) === '1,2,loose');
  const big = Buffer.alloc(100000, 7); h.send(Buffer.concat([pk(2, ''), big])); await wait(80); ok('large packet', a.bin[1].length === 100005);
  a.close(); await wait(60); ok('others told about the drop', (await h.get('away')).id === 2); h.send(pk(2, 'while away')); await wait(30);
  const a2 = await cli(); a2.tx({ t: 'resume', room: H.room, id: 2, token: A.token, got: 1 }); const R = await a2.get('resumed'); await wait(50); ok('resume replays what was missed', R && R.got === 1 && a2.bin.length === 2 && f(a2.bin[1]) === '0,1,while away' && (await h.get('back')).id === 2);
  const x = await cli(); x.tx({ t: 'resume', room: H.room, id: 2, token: 'nope', got: 0 }); ok('stolen seat refused', !!(await x.get('closed')));
  h.tx({ t: 'info', run: true, day: 4 }); x.tx({ t: 'list', v: '1' }); const L2 = await x.get('rooms'); ok('room info updates', L2.list[0].run && L2.list[0].day === 4 && L2.list[0].n === 3);
  b.tx({ t: 'kick', id: 2 }); await wait(40); ok('only the host can kick', !a2.log.find(m => m.t === 'closed')); h.tx({ t: 'kick', id: B.id }); ok('kick', !!(await b.get('closed')) && (await h.get('leave')).id === B.id);
  const c = await cli(), d = await cli(); c.tx({ t: 'join', room: H.room, v: '1' }); d.tx({ t: 'join', room: H.room, v: '1' }); await wait(50); const e = await cli(); e.tx({ t: 'join', room: H.room, v: '1' }); ok('full room refused', /full/.test((await e.get('err')).m));
  c.close(); await wait(900); ok('seat freed after the grace time', a2.log.some(m => m.t === 'leave' && m.id === 4));
  h.close(); await wait(900); ok('room closes when the host is gone', !!(await a2.get('closed'))); e.tx({ t: 'list', v: '1' }); ok('list is empty', (await e.get('rooms')).list.length === 0);
  const g = await cli(); g.send('{broken'); await wait(80); ok('garbage disconnects', g.dead); const s = await cli(); try { for (let i = 0; i < 24; i++) s.send(Buffer.alloc(200000)); } catch (q) { } await wait(400); ok('flood disconnects', s.dead); const y = await fetch('http://127.0.0.1:' + PORT + '/health'); ok('health page', (await y.json()).ok);
  p.kill(); console.log(bad ? bad + ' FAILED' : 'SERVER TEST DONE'); process.exit(bad ? 1 : 0);
})();
