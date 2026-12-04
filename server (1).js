// Servidor do Favela Room: serve o jogo (index.html) e conecta os jogadores por WebSocket.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const MAX = 40;                 // máximo de jogadores ao mesmo tempo
let nextId = 1;
const clients = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  try {
    const html = fs.readFileSync(path.join(__dirname, 'index.html'));
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(html);
  } catch (e) {
    res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('index.html nao encontrado no repositorio');
  }
});
process.on('uncaughtException', e => console.error('erro:', e));

const wss = new WebSocketServer({ server, maxPayload: 8192 });
const num = v => typeof v === 'number' && isFinite(v);
const send = (w, m) => { if (w.readyState === 1) w.send(JSON.stringify(m)); };

// só aceita os campos que o jogo usa (cor, acessório, posição, direção, mãos)
function clean(d) {
  const o = {};
  if (num(d.c)) o.c = d.c;
  if (num(d.a)) o.a = d.a;
  if (num(d.x)) o.x = d.x;
  if (num(d.z)) o.z = d.z;
  if (num(d.yaw)) o.yaw = d.yaw;
  if (Array.isArray(d.h)) o.h = d.h.slice(0, 6).map(v => (num(v) ? v : null));
  return o;
}

wss.on('connection', ws => {
  if (clients.size >= MAX) return ws.close();
  const id = 'p' + nextId++;
  ws.id = id; ws.p = {}; ws.last = 0;
  clients.set(id, ws);
  send(ws, { t: 'hello', id, list: [...clients.values()].filter(o => o !== ws).map(o => ({ id: o.id, p: o.p })) });

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'p' && m.d && typeof m.d === 'object') {
      const now = Date.now();
      if (now - ws.last < 20) return;          // limite de ~50 atualizações por segundo
      ws.last = now;
      Object.assign(ws.p, clean(m.d));
      clients.forEach(o => { if (o !== ws) send(o, { t: 'p', id, d: ws.p }); });
    } else if (m.t === 'e' && m.topic === 'rtc' && m.data && typeof m.data === 'object') {
      const target = clients.get(m.data.to);   // sinalização da voz vai só para quem deve receber
      if (target) send(target, { t: 'e', id, topic: 'rtc', data: m.data });
    }
  });

  ws.on('close', () => {
    clients.delete(id);
    clients.forEach(o => send(o, { t: 'left', id }));
  });
});

server.listen(process.env.PORT || 3000, '0.0.0.0', () => console.log('Favela Room no ar'));
