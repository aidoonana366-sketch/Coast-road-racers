// One Room object per room code. It passes messages between the host and the guests.
export default {
  fetch(req, env) {
    const u = new URL(req.url);
    if (u.pathname !== '/ws') return env.ASSETS.fetch(req);
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('expected websocket', { status: 426 });
    const room = u.searchParams.get('room') || '';
    return env.ROOMS.get(env.ROOMS.idFromName(room)).fetch(req);
  }
};
export class Room {
  constructor(ctx) { this.ctx = ctx; ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong')); }
  list() { return this.ctx.getWebSockets().map(w => [w, w.deserializeAttachment()]).filter(x => x[1] && !x[1].gone); }
  async fetch(req) {
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    this.join(server, new URL(req.url));
    return new Response(null, { status: 101, webSocket: client });
  }
  join(ws, u) {
    const id = u.searchParams.get('id'), key = u.searchParams.get('key'), host = id === u.searchParams.get('room');
    const all = this.list(), old = all.find(x => x[1].id === id);
    const refuse = e => { ws.send(JSON.stringify({ e })); ws.close(1000, e); };
    if (old) {
      if (old[1].key !== key) return refuse('unavailable-id');
      old[0].serializeAttachment({ ...old[1], gone: true }); old[0].close(1000, 'replaced');
    }
    const h = all.find(x => x[1].host);
    if (!host && !h) return refuse('peer-unavailable');
    if (all.length >= 12) return refuse('full');
    ws.serializeAttachment({ id, key, host });
    ws.send(JSON.stringify({ e: 'ok' }));
    if (!host) h[0].send(JSON.stringify({ e: 'join', from: id }));
  }
  webSocketMessage(ws, text) {
    const me = ws.deserializeAttachment();
    if (!me || me.gone || text.length > 8000) return;
    let m; try { m = JSON.parse(text); } catch { return; }
    if (m.d === undefined) return;
    const to = this.list().find(x => me.host ? x[1].id === m.to : x[1].host);
    if (to) to[0].send(JSON.stringify({ from: me.id, d: m.d }));
  }
  webSocketClose(ws) { this.left(ws); }
  webSocketError(ws) { this.left(ws); }
  left(ws) {
    const me = ws.deserializeAttachment();
    if (!me || me.gone) return;
    ws.serializeAttachment({ ...me, gone: true });
    for (const [w, a] of this.list()) if (me.host || a.host) w.send(JSON.stringify({ e: 'bye', from: me.id }));
  }
}
