const http = require('http');
const https = require('https');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const UUID = (process.env.UUID || '').replace(/-/g, '').toLowerCase();
const UP_UUID = (process.env.UPSTREAM_UUID || '').replace(/-/g, '').toLowerCase();
const UP_HOST = process.env.UPSTREAM_HOST || 'svc-core-app.de.deplexo.com';
const UP_PATH = process.env.UPSTREAM_PATH || '/ch/us';
const PORT = process.env.PORT || 8080;

function uuidBytes(hex) { return Buffer.from(hex, 'hex'); }

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.setHeader('content-type', 'application/json');
    return res.end(JSON.stringify({ ok: true, service: 'prisma-harbor2', uuidSet: !!UUID, upstreamSet: !!UP_UUID }));
  }
  res.statusCode = 404; res.end('not found');
});

const wss = new WebSocketServer({ server, path: '/ch/us' });

wss.on('connection', (ws) => {
  const hb = setInterval(() => { if (ws.readyState === 1) ws.ping(); }, 25000);
  let stage = 0, buf = Buffer.alloc(0), seq = 0, session = null, dlReq = null, closed = false;
  const queue = [];
  let posting = false;

  function cleanup() {
    if (closed) return; closed = true;
    clearInterval(hb);
    if (dlReq) dlReq.destroy();
    try { ws.close(); } catch {}
  }
  ws.on('close', cleanup);
  ws.on('error', cleanup);

  function postChunk(data) {
    queue.push(data);
    pump();
  }
  function pump() {
    if (posting || closed) return;
    const data = queue.shift();
    if (!data) return;
    posting = true;
    const mySeq = seq++;
    const req = https.request({
      host: UP_HOST, port: 443, method: 'POST',
      path: `${UP_PATH}/${session}/${mySeq}`,
      headers: {
        'Content-Type': 'application/octet-stream',
        'Content-Length': data.length,
        'Referer': `https://${UP_HOST}${UP_PATH}/?x_padding=${'X'.repeat(200)}`,
        'Accept': '*/*',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
      },
    }, (res) => {
      console.log('post status',mySeq,res.statusCode);res.resume();
      res.on('end', () => { posting = false; pump(); });
    });
    req.on('error', (e) => { console.log('post err', mySeq, e.code || e.message); posting = false; cleanup(); });
    req.end(data);
  }

  function startDownload() {
    dlReq = https.request({
      host: UP_HOST, port: 443, method: 'GET',
      path: `${UP_PATH}/${session}`,
      headers: {
        'Referer': `https://${UP_HOST}${UP_PATH}/?x_padding=${'X'.repeat(200)}`,
        'Accept': '*/*',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
      },
    }, (res) => {
      console.log('download status', res.statusCode);
      if (res.statusCode !== 200) { res.resume(); return cleanup(); }
      res.on('data', (d) => { if (ws.readyState === 1) ws.send(d); });
      res.on('end', cleanup);
      res.on('error', cleanup);
    });
    dlReq.on('error', (e) => { console.log('download err', e.code || e.message); cleanup(); });
    dlReq.end();
  }

  ws.on('message', (data) => {
    if (stage === 1) { postChunk(Buffer.from(data)); return; }
    buf = Buffer.concat([buf, Buffer.from(data)]);
    if (buf.length < 24) return;
    if (buf[0] !== 0) return cleanup();
    const id = buf.subarray(1, 17).toString('hex');
    if (UUID && id !== UUID) return cleanup();
    const addLen = buf[17];
    let off = 18 + addLen;
    if (buf.length < off + 4) return;
    const cmd = buf[off];
    const port = buf.readUInt16BE(off + 1);
    const atyp = buf[off + 3];
    // target bytes from cmd..end of address, to reuse verbatim upstream
    let addrEnd;
    if (atyp === 1) addrEnd = off + 4 + 4;
    else if (atyp === 2) addrEnd = off + 4 + 1 + buf[off + 4];
    else if (atyp === 3) addrEnd = off + 4 + 16;
    else return cleanup();
    if (buf.length < addrEnd) return;
    if (cmd !== 1) return cleanup();
    if (!UP_UUID) return cleanup();
    stage = 1;
    session = crypto.randomUUID();
    const header = Buffer.concat([
      Buffer.from([0]), uuidBytes(UP_UUID), Buffer.from([0]),
      buf.subarray(off, addrEnd),
    ]);
    const rest = buf.subarray(addrEnd);
    startDownload();
    postChunk(rest.length ? Buffer.concat([header, rest]) : header);
  });
});

server.listen(PORT, '0.0.0.0', () => console.log('listening', PORT));
