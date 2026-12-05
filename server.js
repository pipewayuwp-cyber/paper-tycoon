// Paper Tycoon online server — no dependencies, Node 18+
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const MAX_ROOMS = 300, MAX_PER_ROOM = 12, MAX_BODY = 16 * 1024;
const NAME = /^[a-z0-9][a-z0-9_.-]{0,47}$/;
const ID = /^[a-z0-9]{6,24}$/;
const TOPIC = /^[a-z][a-z0-9_.-]{0,47}$/;
const MIME = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.webmanifest': 'application/manifest+json', '.png': 'image/png', '.svg': 'image/svg+xml'
};

const rooms = new Map(); // roomName -> Map(peerId -> {res, presence})

const sse = (res, ev, data) => res.write('event: ' + ev + '\ndata: ' + JSON.stringify(data) + '\n\n');
const snapshot = r => [...r.entries()].map(([id, c]) => ({ id, presence: c.presence }));
const broadcastPeers = r => { const s = snapshot(r); for (const c of r.values()) sse(c.res, 'peers', s); };

function readBody(req, cb) {
  let n = 0; const chunks = [];
  req.on('data', d => { n += d.length; if (n > MAX_BODY) { req.destroy(); return; } chunks.push(d); });
  req.on('end', () => { try { cb(JSON.parse(Buffer.concat(chunks).toString('utf8'))); } catch (e) { cb(null); } });
}

function events(req, res, q) {
  const name = q.get('room') || '', id = q.get('id') || '';
  if (!NAME.test(name) || !ID.test(id)) { res.writeHead(400); return res.end('bad request'); }
  let r = rooms.get(name);
  if (!r) {
    if (rooms.size >= MAX_ROOMS) { res.writeHead(503); return res.end('busy'); }
    r = new Map(); rooms.set(name, r);
  }
  if (!r.has(id) && r.size >= MAX_PER_ROOM) { res.writeHead(503); return res.end('room full'); }
  res.writeHead(200, {
    'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform',
    'Connection': 'keep-alive', 'X-Accel-Buffering': 'no'
  });
  res.write('retry: 2000\n\n');
  const old = r.get(id);
  const client = { res, presence: old ? old.presence : {} };
  r.set(id, client);
  if (old && old.res !== res) { try { old.res.end(); } catch (e) {} }
  broadcastPeers(r);
  const hb = setInterval(() => { try { res.write(':\n\n'); } catch (e) {} }, 20000);
  req.on('close', () => {
    clearInterval(hb);
    const rr = rooms.get(name);
    if (!rr || rr.get(id) !== client) return;
    rr.delete(id);
    if (rr.size === 0) rooms.delete(name); else broadcastPeers(rr);
  });
}

function message(req, res) {
  readBody(req, b => {
    const r = b && rooms.get(b.room);
    const me = r && r.get(b.id);
    if (!me) { res.writeHead(404); return res.end('no such peer'); }
    if (b.type === 'presence') {
      if (!b.data || typeof b.data !== 'object' || JSON.stringify(b.data).length > 2048) { res.writeHead(400); return res.end('bad presence'); }
      me.presence = b.data; broadcastPeers(r);
    } else if (b.type === 'emit' && b.data && TOPIC.test(String(b.data.topic))) {
      for (const [id, c] of r) if (id !== b.id) sse(c.res, 'msg', { topic: b.data.topic, data: b.data.data, from: b.id });
    } else { res.writeHead(400); return res.end('bad message'); }
    res.writeHead(204); res.end();
  });
}

const ASSETS = {
  '/sw.js': { type: 'text/javascript; charset=utf-8', body: "self.addEventListener('install',()=>self.skipWaiting());\nself.addEventListener('activate',e=>e.waitUntil(clients.claim()));\nself.addEventListener('fetch',e=>{\n  const u=new URL(e.request.url);\n  if(e.request.method!=='GET'||u.origin!==location.origin||u.pathname==='/events'||u.pathname==='/health')return;\n  e.respondWith(fetch(e.request).then(r=>{const c=r.clone();caches.open('pt1').then(x=>x.put(e.request,c));return r}).catch(()=>caches.match(e.request)));\n});\n" },
  '/manifest.webmanifest': { type: 'application/manifest+json', body: "{\"name\":\"\u0e40\u0e28\u0e23\u0e29\u0e10\u0e35\u0e01\u0e23\u0e30\u0e14\u0e32\u0e29\",\"short_name\":\"\u0e40\u0e28\u0e23\u0e29\u0e10\u0e35\u0e01\u0e23\u0e30\u0e14\u0e32\u0e29\",\"start_url\":\"/\",\"display\":\"standalone\",\"background_color\":\"#e9dfc9\",\"theme_color\":\"#e9dfc9\",\"icons\":[{\"src\":\"/icon-192.png\",\"sizes\":\"192x192\",\"type\":\"image/png\"},{\"src\":\"/icon-512.png\",\"sizes\":\"512x512\",\"type\":\"image/png\"}]}" },
  '/icon-192.png': { type: 'image/png', body: Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAIAAADdvvtQAAAEP0lEQVR4nO3cQU4bQRBG4SHKWVghkRuwZcVhuQE3yIINnCYLI7DGNoF5pvuv8vuWEVFclTeDYay+erm/XaStfs1+AarNgIQYkBADEmJAQgxIiAEJMSAhBiTEgIQYkBADEmJAQgxIiAEJMSAhBiTEgIQYkBADEmJAQgxIiAEJMSAhBiTEgIQYkBADEmJAQgxIiAEJMSAhBiTEgIQYkBADEmJAQn7PfgHfcP34NPsljPP6cDf7JXzJVfgxvxcVzVHhJeUGZDormSUlBmQ6pwQ2FBeQ9fxXVEZZP4VZz1dEbSnlDhS1lBJC7kMRdyDr2SBkaREBaZuEhuYHlLCFuqZvb3JA0+dvYO4OZwZkPecycZPzv4WptGkBefs5r1n7rPQ0/t3NzZ/Vnzw//53wOpgeU8z5ReLmy+Vw6fuq/Af83BTjf7tY5g70+dL3vyY5ox5T7KvxJvore9/2xSP1mGKlQEAbVhm4/R5THJoQkD9//Zzxu02/A22+CqMu3x5THJUekMJFBwSvv5DLt8cUp0QHpHwGJMSAhBiQEAMSEh0QfB4U8jipxxSnRAekfOkBbb7+oi7cHlMclR6QwhUIaMNVGHjh9pjiUIGAlm+uMnbvPaZYKfOJxN1Cq3+ktccU+8oEtHPqP6DW0ntMsVMsoJ2Kiz7UY4oa74EUy4CEGJAQAxJiQEIMSIgBCTEgIQYkxICElHyUMUCPB1UDGNDaqUfltY7tGcaAPvQ7/WkA3wO9aXn60wAGtCx9T38awICEGFDn058GMCAhlx5Q79OfBrj0gAQZkBADEmJAQgxIyKUH1Pv0pwEuPSBBBtT59KcBDEiIAS1L39OfBjCgNy1PfxrATyR+6Hf60wAGtNbp9KcBDOg4c/ki3wMJMSAhBiTEgIQYkBADEmJAQgxIiAEJMSAhJR9l9HhQ1WOKYgH1OP2pxxQ7ZQLqcfpTjyn21XgP1OP0px5TrBQIqMfpTz2mOFQgICVLD6jH6U89pjgqPSCFiw6ox+lPPaY4JTog5TMgIQYkxICEGJCQ6IB6nP7UY4pTogNSvvSAepz+1GOKo9IDUrgJAb0+3H3r63uc/jRmiu/ulqtxB+px+lOPKVbKfCKxx+lPPabYd/VyfzvlH75+fNr8d3t8HP3sU4z//rUUugPtq5jLoR5T1HgPpFjTAppyv21s1j5n3oFs6FwmbtJvYUImB+RNiJu7w/l3IBsipm9vfkBLwBaKSthbREBLxi5qCdlYSkBLzEZKyNlVUEBL0l6SRW1p2rOwT5DHZL1FpbOTGNCOGa0E1rMkB7RjRpndvEsPaN9FxRTezbtKASlQ1k9hKseAhBiQEAMSYkBCDEiIAQkxICEGJMSAhBiQEAMSYkBCDEiIAQkxICEGJMSAhBiQEAMSYkBCDEiIAQkxICEGJMSAhBiQEAMSYkBCDEiIAQkxICEGJMSAhBiQEAMS8g+iQk9Chvt1sAAAAABJRU5ErkJggg==", 'base64') },
  '/icon-512.png': { type: 'image/png', body: Buffer.from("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", 'base64') }
};

function serveStatic(req, res, pathname) {
  const p = pathname === '/' ? '/index.html' : pathname;
  const a = ASSETS[p];
  if (a) {
    res.writeHead(200, { 'Content-Type': a.type, 'Cache-Control': p === '/sw.js' ? 'no-cache' : 'public, max-age=3600' });
    return res.end(a.body);
  }
  if (p !== '/index.html') { res.writeHead(404); return res.end('not found'); }
  fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
    if (err) { res.writeHead(404); return res.end('index.html not found'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
}

http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'GET' && u.pathname === '/events') return events(req, res, u.searchParams);
  if (req.method === 'POST' && u.pathname === '/msg') return message(req, res);
  if (req.method === 'GET' && u.pathname === '/health') { res.writeHead(200); return res.end('ok'); }
  if (req.method === 'GET') return serveStatic(req, res, decodeURIComponent(u.pathname));
  res.writeHead(405); res.end();
}).listen(PORT, () => console.log('Paper Tycoon on port ' + PORT));
