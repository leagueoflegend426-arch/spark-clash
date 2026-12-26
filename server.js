// Spark Clash on a Render web service: hands out the game, and passes messages along for friends whose
// home networks refuse a direct line. Whoever can open the page can also play.
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib'), crypto = require('crypto'), { WebSocketServer } = require('ws');
const TYPES = { '.html': 'text/html; charset=utf-8', '.jpg': 'image/jpeg' }, FILES = {};
for (const [url, name] of [['/', 'index.html'], ['/index.html', 'index.html'], ['/preview.jpg', 'preview.jpg']]) {
  const body = fs.readFileSync(path.join(__dirname, name)), type = TYPES[path.extname(name)];
  FILES[url] = { body, type, tag: '"' + crypto.createHash('sha1').update(body).digest('hex').slice(0, 16) + '"', gz: type.startsWith('text') ? zlib.gzipSync(body, { level: 9 }) : null };
}
const server = http.createServer((q, r) => {
  const url = q.url.split('?')[0]; if (url === '/health') { r.end('ok'); return; }
  const f = FILES[url]; if (!f || (q.method !== 'GET' && q.method !== 'HEAD')) { r.statusCode = 404; r.end('Not found'); return; }
  r.setHeader('ETag', f.tag); r.setHeader('Cache-Control', 'no-cache'); r.setHeader('Vary', 'Accept-Encoding');      // always asks for the newest version
  if ((q.headers['if-none-match'] || '').replace('W/', '') === f.tag) { r.statusCode = 304; r.end(); return; }
  r.setHeader('Content-Type', f.type); let b = f.body; if (f.gz && /\bgzip\b/.test(q.headers['accept-encoding'] || '')) { b = f.gz; r.setHeader('Content-Encoding', 'gzip'); }
  r.setHeader('Content-Length', b.length); r.end(q.method === 'HEAD' ? undefined : b);
});
// ---- rooms. host ↔ server: "guestId|message", "+" somebody came, "-" somebody went, nothing after the bar: send them away. guest ↔ server: just the message
const rooms = new Map(), wss = new WebSocketServer({ noServer: true, maxPayload: 65536, perMessageDeflate: false }), MAX_ROOMS = 200, MAX_GUESTS = 8;
const tell = (ws, m) => { if (ws && ws.readyState === 1) ws.send(m); };
server.on('upgrade', (q, sock, head) => {
  let u; try { u = new URL(q.url, 'http://x'); } catch (e) { sock.destroy(); return; }
  const p = u.searchParams, host = p.get('host'), join = p.get('join'), code = host || join, id = p.get('pid') || '', key = p.get('key') || '';
  if (u.pathname !== '/relay' || !/^[A-Z]{4}$/.test(code || '') || (host ? !/^\w{8,40}$/.test(key) : !/^[\w-]{4,64}$/.test(id))) { sock.destroy(); return; }
  wss.handleUpgrade(q, sock, head, ws => {
    sock.setNoDelay(true); ws.alive = true; ws.n = 0; ws.on('pong', () => { ws.alive = true; }); ws.on('error', () => { });
    if (host) {
      let R = rooms.get(code); if (R && R.key !== key) { if (R.host) { ws.close(4003, 'taken'); return; } for (const g of R.guests.values()) g.close(4001, 'closed'); rooms.delete(code); R = null; }
      if (!R) { if (rooms.size >= MAX_ROOMS) { ws.close(4008, 'busy'); return; } rooms.set(code, R = { key, host: null, guests: new Map(), t: null }); }
      clearTimeout(R.t); const old = R.host; R.host = ws; if (old) old.close(4000); for (const g of R.guests.keys()) tell(ws, g + '|+');
      ws.on('message', d => { if (!ok(ws)) return; const s = d.toString(), k = s.indexOf('|'), g = R.guests.get(s.slice(0, k)); if (!g) return; if (k === s.length - 1) g.close(4001, 'sent away'); else tell(g, s.slice(k + 1)); });
      ws.on('close', () => { if (R.host !== ws) return; R.host = null; R.t = setTimeout(() => { for (const g of R.guests.values()) g.close(4001, 'closed'); if (rooms.get(code) === R) rooms.delete(code); }, 12000); });      // a blip is not the end of the room
    } else {
      const R = rooms.get(code); if (!R) { ws.close(4004, 'no such room'); return; } if (!R.guests.has(id) && R.guests.size >= MAX_GUESTS) { ws.close(4008, 'full'); return; }
      const old = R.guests.get(id); R.guests.set(id, ws); if (old) old.close(4000); tell(R.host, id + '|+');
      ws.on('message', d => { if (ok(ws)) tell(R.host, id + '|' + d.toString()); });
      ws.on('close', () => { if (R.guests.get(id) !== ws) return; R.guests.delete(id); tell(R.host, id + '|-'); });
    }
  });
});
const ok = ws => { if (++ws.n > 3000) { ws.close(4009, 'too much'); return false; } return true; };      // five guests at 60 a second is 300; this is per second
setInterval(() => { for (const ws of wss.clients) ws.n = 0; }, 1000);
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 25000);
server.listen(process.env.PORT || 10000, process.env.HOST || '0.0.0.0', () => console.log('Spark Clash is up'));
