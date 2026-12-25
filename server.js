// 監視カメラサイト サーバー（シグナリング中継＋端末状態の保持）
//   npm install && npm start
//   端末(z): http://localhost:8080/z
//   ホスト(x): http://localhost:8080/x
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const PUB = path.join(__dirname, 'public');

/** 端末の状態（メモリ上のみ。再起動で消える） */
const devices = new Map();
let order = [];
const hosts = new Set();

const light = d => ({
  id: d.id, name: d.name, online: d.online, firstSeen: d.firstSeen, lastSeen: d.lastSeen,
  info: d.info, state: d.state, screen: d.screen, capInterval: d.capInterval,
  cam: d.cam, scr: d.scr,
});
const full = d => ({ ...light(d), snaps: d.snaps, files: d.files });

const TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
};

function safeHttpUrl(raw) {
  try {
    const u = new URL(String(raw || ''));
    return (u.protocol === 'http:' || u.protocol === 'https:') ? u.href : '';
  } catch {
    return '';
  }
}

/* ---------- 静的配信 ---------- */
const server = http.createServer((req, res) => {
  let p;
  try {
    p = decodeURIComponent(new URL(req.url || '/', 'http://localhost').pathname);
  } catch {
    res.writeHead(400);
    return res.end('bad request');
  }

  if (p === '/' || p === '/z') p = '/z.html';
  else if (p === '/x') p = '/x.html';

  const relPath = path.normalize(p).replace(/^([/\\]|\.\.[/\\])+/, '');
  const file = path.resolve(PUB, relPath);
  const pubRoot = path.resolve(PUB) + path.sep;
  if (!file.startsWith(pubRoot)) {
    res.writeHead(403);
    return res.end('forbidden');
  }

  fs.readFile(file, (err, buf) => {
    if (err) {
      res.writeHead(404);
      return res.end('not found');
    }
    res.writeHead(200, {
      'content-type': TYPES[path.extname(file)] || 'application/octet-stream',
      'cache-control': 'no-store',
    });
    res.end(buf);
  });
});

/* ---------- WebSocket ---------- */
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 * 1024 });
const sendTo = (ws, obj) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); };
const toHosts = obj => { for (const h of hosts) sendTo(h, obj); };

function renumber() {
  order.forEach((id, i) => {
    const d = devices.get(id);
    if (d) d.name = '端末' + (i + 1);
  });
}

wss.on('connection', ws => {
  ws.meta = {};

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    /* ---- 接続登録 ---- */
    if (m.t === 'hello') {
      if (m.role === 'device') {
        const id = String(m.id || 'dev').slice(0, 80);
        let d = devices.get(id);
        if (!d) {
          d = {
            id, name: '', online: true, firstSeen: Date.now(), lastSeen: Date.now(),
            info: {}, state: {}, screen: { mode: 'cam', payload: null }, capInterval: 2000,
            cam: null, scr: null, snaps: [], files: [], ws: null,
          };
          devices.set(id, d);
          order.push(id);
        }
        renumber();
        d.ws = ws;
        d.online = true;
        d.lastSeen = Date.now();
        if (m.info && typeof m.info === 'object') d.info = m.info;
        ws.meta = { role: 'device', id };

        sendTo(ws, { t: 'msg', body: { cmd: 'init', screen: d.screen, capInterval: d.capInterval } });
        toHosts({ t: 'devices', list: [...devices.values()].map(light) });
        toHosts({ t: 'ev', deviceId: id, body: { t: 'presence', online: true, lastSeen: d.lastSeen } });
      } else if (m.role === 'host') {
        hosts.add(ws);
        ws.meta = { role: 'host' };
        sendTo(ws, { t: 'devices', list: [...devices.values()].map(full) });
      }
      return;
    }

    /* ---- ホスト → 端末 コマンド ---- */
    if (ws.meta.role === 'host' && m.t === 'cmd') {
      const d = devices.get(m.deviceId);
      if (!d || !d.ws) return;
      const b = Object.assign({}, m.body || {});
      if (b.cmd === 'screen') {
        d.screen = { mode: b.mode, payload: b.payload ?? null };
      } else if (b.cmd === 'capture') {
        d.capInterval = Number(b.ms) || 0;
      } else if (b.cmd === 'openurl') {
        const safe = safeHttpUrl(b.url);
        if (!safe) return;
        b.url = safe;
      }
      sendTo(d.ws, { t: 'msg', body: b });
      return;
    }

    /* ---- 端末の削除 ---- */
    if (ws.meta.role === 'host' && m.t === 'del') {
      const d = devices.get(m.deviceId);
      if (!d) return;
      sendTo(d.ws, { t: 'msg', body: { cmd: 'bye' } });
      devices.delete(m.deviceId);
      order = order.filter(x => x !== m.deviceId);
      renumber();
      toHosts({ t: 'devices', list: [...devices.values()].map(light) });
      return;
    }

    /* ---- 端末 → ホスト イベント ---- */
    if (ws.meta.role === 'device' && m.t === 'ev') {
      const d = devices.get(ws.meta.id);
      if (!d) return;
      const b = m.body || {};
      if (b.t === 'state' && b.state && typeof b.state === 'object') {
        Object.assign(d.state, b.state);
      } else if (b.t === 'frame') {
        if (b.kind === 'cam') d.cam = b.data;
        else d.scr = b.data;
      } else if (b.t === 'snap') {
        d.snaps.unshift({ t: Date.now(), data: b.data });
        if (d.snaps.length > 60) d.snaps.pop();
      } else if (b.t === 'files') {
        d.files = Array.isArray(b.files) ? b.files : [];
      }
      d.lastSeen = Date.now();
      toHosts({ t: 'ev', deviceId: d.id, body: b });
    }
  });

  ws.on('close', () => {
    if (ws.meta.role === 'device') {
      const d = devices.get(ws.meta.id);
      if (d && d.ws === ws) {
        d.ws = null;
        d.online = false;
        d.lastSeen = Date.now();
        toHosts({ t: 'ev', deviceId: d.id, body: { t: 'presence', online: false, lastSeen: d.lastSeen } });
      }
    } else if (ws.meta.role === 'host') {
      hosts.delete(ws);
    }
  });
});

server.listen(PORT, () => console.log(`\n  端末(z): http://localhost:${PORT}/z\n  ホスト(x): http://localhost:${PORT}/x\n`));
