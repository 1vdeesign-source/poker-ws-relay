/**
 * Cloudflare Worker + Durable Object (WebSocket Hibernation API)
 * Общий WebSocket-ретранслятор комнат для Покера и RTS (работает на Workers Free Plan БЕЗ карты).
 *
 * Маршруты:
 *   GET /           -> проверка статуса (JSON)
 *   GET /ws?room=<id>&role=host|guest&peerId=<id>[&token=<sessionToken>] -> WebSocket Upgrade
 *
 * Опциональная переменная окружения:
 *   ALLOWED_ORIGINS -> домены через запятую (например: https://user.github.io,https://web.telegram.org)
 *                      Если не задана — принимаются подключения с любых доменов (удобно для тестов).
 */
import { DurableObject } from 'cloudflare:workers';

function isOriginAllowed(request, env) {
  const allowedRaw = String(env.ALLOWED_ORIGINS || '').trim();
  if (!allowedRaw || allowedRaw === '*') return true;
  const origin = (request.headers.get('Origin') || '').replace(/\/$/, '');
  if (!origin) return true;
  const list = allowedRaw.split(',').map((s) => s.trim().replace(/\/$/, '')).filter(Boolean);
  return list.includes(origin);
}

export class GameRoom extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // Edge-level ping/pong без пробуждения Durable Object из гибернации
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
  }

  getActiveHosts(excludeWs = null) {
    return this.ctx.getWebSockets('host').filter((s) => s !== excludeWs);
  }

  async fetch(request) {
    const upgradeHeader = (request.headers.get('Upgrade') || '').toLowerCase();
    if (upgradeHeader !== 'websocket') {
      return new Response('Expected WebSocket Upgrade', { status: 426 });
    }

    const url = new URL(request.url);
    const room = String(url.searchParams.get('room') || '').trim().slice(0, 64);
    const role = url.searchParams.get('role') === 'host' ? 'host' : 'guest';
    const peerId = String(url.searchParams.get('peerId') || '').trim().slice(0, 64) || `${role}_${crypto.randomUUID().slice(0, 8)}`;
    const token = String(url.searchParams.get('token') || '').trim().slice(0, 64);

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    if (role === 'host') {
      const existingHosts = this.getActiveHosts();
      if (existingHosts.length > 0) {
        const sameOwner = existingHosts.every((oldWs) => {
          try {
            const att = oldWs.deserializeAttachment();
            return !!(att && att.token && token && att.token === token);
          } catch (e) {
            return false;
          }
        });

        if (!sameOwner) {
          server.accept();
          try {
            server.send(JSON.stringify({ _sys: 'error', errorType: 'unavailable-id', target: room }));
          } catch (e) {}
          try { server.close(4001, 'unavailable-id'); } catch (e) {}
          return new Response(null, { status: 101, webSocket: client });
        }

        // Тот же самый хост переподключается (например после сна телефона): заменяем старый сокет
        existingHosts.forEach((oldWs) => {
          try { oldWs.close(1000, 'reclaimed'); } catch (e) {}
        });
      }

      this.ctx.acceptWebSocket(server, ['host', `p:${peerId}`]);
      server.serializeAttachment({ role: 'host', peerId, room, token });
      try {
        server.send(JSON.stringify({ _sys: 'open', id: peerId }));
      } catch (e) {}

      return new Response(null, { status: 101, webSocket: client });
    }

    // Guest connection
    const hosts = this.getActiveHosts();
    if (hosts.length === 0) {
      server.accept();
      try {
        server.send(JSON.stringify({ _sys: 'error', errorType: 'peer-unavailable', target: room }));
      } catch (e) {}
      try { server.close(4004, 'peer-unavailable'); } catch (e) {}
      return new Response(null, { status: 101, webSocket: client });
    }

    // Если гость с таким же peerId уже висит в этой комнате — закрываем старое соединение
    const dupGuests = this.ctx.getWebSockets(`p:${peerId}`);
    dupGuests.forEach((oldWs) => {
      try { oldWs.close(4002, 'replaced'); } catch (e) {}
    });

    this.ctx.acceptWebSocket(server, ['guest', `p:${peerId}`]);
    server.serializeAttachment({ role: 'guest', peerId, room });

    const hostWs = hosts[hosts.length - 1];
    let hostPeerId = room;
    try {
      const hAtt = hostWs.deserializeAttachment();
      if (hAtt && hAtt.peerId) hostPeerId = hAtt.peerId;
    } catch (e) {}

    try {
      hostWs.send(JSON.stringify({ _sys: 'guest_open', peerId }));
    } catch (e) {}
    try {
      server.send(JSON.stringify({ _sys: 'conn_open', peerId: hostPeerId }));
    } catch (e) {}

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    if (typeof message !== 'string') return;
    if (message === 'ping' || message === 'pong') return;

    let msg;
    try {
      msg = JSON.parse(message);
    } catch (e) {
      return;
    }
    if (!msg || typeof msg !== 'object') return;

    let att;
    try {
      att = ws.deserializeAttachment();
    } catch (e) {
      att = null;
    }
    if (!att) return;

    if (att.role === 'guest') {
      if (msg._sys === 'close') {
        try { ws.close(1000, 'guest_close'); } catch (e) {}
        return;
      }
      if (msg._sys === 'data') {
        const hosts = this.getActiveHosts();
        if (hosts.length === 0) {
          try { ws.close(1000, 'host_gone'); } catch (e) {}
          return;
        }
        const hostWs = hosts[hosts.length - 1];
        try {
          hostWs.send(JSON.stringify({ _sys: 'data', from: att.peerId, d: msg.d }));
        } catch (e) {}
      }
      return;
    }

    if (att.role === 'host') {
      const targetId = typeof msg.to === 'string' ? msg.to : '';
      if (!targetId) return;
      const targets = this.ctx.getWebSockets(`p:${targetId}`);
      if (msg._sys === 'data') {
        const payload = JSON.stringify({ _sys: 'data', from: att.peerId, d: msg.d });
        targets.forEach((gWs) => {
          try { gWs.send(payload); } catch (e) {}
        });
      } else if (msg._sys === 'close') {
        targets.forEach((gWs) => {
          try { gWs.close(1000, 'host_closed_conn'); } catch (e) {}
        });
      }
    }
  }

  handleDisconnect(ws) {
    let att;
    try {
      att = ws.deserializeAttachment();
    } catch (e) {
      att = null;
    }
    if (!att) return;

    if (att.role === 'guest') {
      // Если этот гость не был сразу же заменён новым сокетом с тем же peerId — уведомляем хоста
      const remainingSame = this.ctx.getWebSockets(`p:${att.peerId}`).filter((s) => s !== ws);
      if (remainingSame.length === 0) {
        const hosts = this.getActiveHosts();
        if (hosts.length > 0) {
          try {
            hosts[hosts.length - 1].send(JSON.stringify({ _sys: 'guest_close', peerId: att.peerId }));
          } catch (e) {}
        }
      }
      return;
    }

    if (att.role === 'host') {
      // Если хост не переподключился (reclaim) и других активных хост-сокетов нет — закрываем гостей
      const otherHosts = this.getActiveHosts(ws);
      if (otherHosts.length === 0) {
        this.ctx.getWebSockets('guest').forEach((gWs) => {
          try { gWs.close(1000, 'host_closed'); } catch (e) {}
        });
      }
    }
  }

  async webSocketClose(ws) {
    this.handleDisconnect(ws);
  }

  async webSocketError(ws) {
    this.handleDisconnect(ws);
    try { ws.close(1011, 'ws_error'); } catch (e) {}
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === 'OPTIONS') {
      return new Response(null, {
        status: 204,
        headers: {
          'Access-Control-Allow-Origin': request.headers.get('Origin') || '*',
          'Access-Control-Allow-Methods': 'GET, OPTIONS',
          'Access-Control-Allow-Headers': 'Content-Type'
        }
      });
    }

    if (url.pathname === '/' || url.pathname === '/health') {
      return new Response(JSON.stringify({
        ok: true,
        service: 'game-ws-relay',
        transport: 'websocket-durable-objects',
        wsEndpoint: '/ws'
      }), {
        status: 200,
        headers: {
          'Content-Type': 'application/json',
          'Access-Control-Allow-Origin': '*'
        }
      });
    }

    if (url.pathname !== '/ws') {
      return new Response('Not found', { status: 404 });
    }

    if (!isOriginAllowed(request, env)) {
      return new Response('Forbidden origin', { status: 403 });
    }

    const room = String(url.searchParams.get('room') || '').trim();
    if (!room || !/^[a-zA-Z0-9_-]{3,64}$/.test(room)) {
      return new Response('Invalid room id', { status: 400 });
    }

    if (!env.GAME_ROOMS) {
      return new Response('Durable Object binding GAME_ROOMS is missing', { status: 500 });
    }

    const stub = env.GAME_ROOMS.get(env.GAME_ROOMS.idFromName(room));
    return stub.fetch(request);
  }
};
