/* 流式传输层：只搬运 Range，不接触密钥、token 或解密逻辑。 */
const streams = new Map();
const pending = new Map();
const MAX_SPAN = 4 * 1024 * 1024;
let seq = 0;

self.addEventListener('install', function (e) { e.waitUntil(self.skipWaiting()); });
self.addEventListener('activate', function (e) { e.waitUntil(self.clients.claim()); });

self.addEventListener('message', function (e) {
  const d = e.data;
  if (!d) return;
  if (d.type === 'config' && d.id) {
    const port = e.ports && e.ports[0];
    if (!port) return;
    const old = streams.get(d.id);
    if (old) { try { old.port.close(); } catch (err) {} }
    streams.set(d.id, {
      id: d.id,
      total: Number(d.total) || 0,
      mime: d.mime || 'application/octet-stream',
      port: port
    });
    port.onmessage = function (ev) {
      const m = ev.data;
      if (!m || m.type !== 'result' || !m.reqId) return;
      const job = pending.get(m.reqId);
      if (!job) return;
      pending.delete(m.reqId);
      clearTimeout(job.timer);
      job.resolve(m.error || !m.buffer ? null : m.buffer);
    };
    try { port.start(); } catch (err) {}
    port.postMessage({ type: 'ready', v: 2 });
  } else if (d.type === 'drop' && d.id) {
    const s = streams.get(d.id);
    if (!s) return;
    try { s.port.close(); } catch (err) {}
    streams.delete(d.id);
  }
});

function readRange(s, start, end) {
  return new Promise(function (resolve) {
    const reqId = ++seq;
    const timer = setTimeout(function () {
      pending.delete(reqId);
      resolve(null);
    }, 15000);
    pending.set(reqId, { resolve: resolve, timer: timer });
    try {
      s.port.postMessage({ type: 'read', reqId: reqId, id: s.id, start: start, end: end });
    } catch (err) {
      pending.delete(reqId);
      clearTimeout(timer);
      resolve(null);
    }
  });
}

self.addEventListener('fetch', function (e) {
  const u = new URL(e.request.url);
  if (u.pathname.indexOf('__vlt_stream') < 0) return;
  e.respondWith(handle(e.request, u));
});

async function handle(req, u) {
  const id = u.searchParams.get('id');
  const s = streams.get(id);
  if (!s) return new Response('no stream', { status: 404 });
  const total = s.total;
  if (!(total > 0)) return new Response('bad total', { status: 416 });
  let start = 0;
  let end = total - 1;
  const range = req.headers.get('range');
  if (range) {
    const m = /bytes=(\d+)-(\d*)/.exec(range);
    if (!m) return new Response('bad range', { status: 416 });
    start = Number(m[1]);
    end = m[2] ? Math.min(Number(m[2]), total - 1) : total - 1;
  }
  if (!(start >= 0 && start < total && end >= start)) {
    return new Response('bad range', { status: 416 });
  }
  const wantEnd = end;
  if (end - start + 1 > MAX_SPAN) end = start + MAX_SPAN - 1;
  const buf = await readRange(s, start, end);
  if (!buf) return new Response('stream timeout', { status: 502 });
  const headers = {
    'Content-Type': s.mime,
    'Accept-Ranges': 'bytes',
    'Content-Length': String(buf.byteLength),
    'Cache-Control': 'no-store'
  };
  let status = 200;
  if (range || end < wantEnd) {
    status = 206;
    headers['Content-Range'] = 'bytes ' + start + '-' + (start + buf.byteLength - 1) + '/' + total;
  }
  return new Response(buf, { status: status, headers: headers });
}
