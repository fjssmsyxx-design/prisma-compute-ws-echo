const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const port = Number(process.env.PORT || 3000);
const startedAt = new Date().toISOString();

function sendJson(res, status, body) {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(payload),
    'cache-control': 'no-store'
  });
  res.end(payload);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url || '/', 'http://localhost');
  if (url.pathname === '/' || url.pathname === '/health' || url.pathname === '/healthz') {
    sendJson(res, 200, {
      ok: true,
      service: 'prisma-compute-ws-echo',
      region: process.env.PRISMA_REGION || null,
      websocket: '/ws',
      startedAt,
      time: new Date().toISOString()
    });
    return;
  }
  sendJson(res, 404, { ok: false, error: 'not_found', path: url.pathname });
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.send(JSON.stringify({
    type: 'hello',
    service: 'prisma-compute-ws-echo',
    region: process.env.PRISMA_REGION || null,
    path: req.url,
    time: new Date().toISOString()
  }));
  ws.on('message', (data, isBinary) => {
    if (ws.readyState === WebSocket.OPEN) ws.send(data, { binary: isBinary });
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);
heartbeat.unref();

server.listen(port, '0.0.0.0', () => {
  console.log(`prisma-compute-ws-echo listening on ${port}`);
});
