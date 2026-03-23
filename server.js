/**
 * Telepresence Rover — Cloud Relay Server
 * 
 * Handles:
 *   1. WebRTC signaling (SDP offer/answer + ICE candidates)
 *   2. Drive command relay (controller → rover)
 *   3. Simple status dashboard on HTTP
 *
 * Clients identify themselves with a `role` on connect:
 *   - "rover"      : the Android phone on the robot
 *   - "controller" : the operator's mobile app / browser
 *
 * A `roomId` groups a rover + controller pair together.
 * Multiple rooms can coexist (e.g. multiple rovers).
 */

const express = require('express');
const http    = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3000;

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocketServer({ server, path: '/ws' });

// rooms[roomId] = { rover: ws|null, controller: ws|null }
const rooms = {};

// ── helpers ──────────────────────────────────────────────────────────────────

function getOrCreateRoom(roomId) {
  if (!rooms[roomId]) rooms[roomId] = { rover: null, controller: null };
  return rooms[roomId];
}

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function roomStatus() {
  const out = {};
  for (const [id, r] of Object.entries(rooms)) {
    out[id] = {
      rover:      r.rover      ? 'connected' : 'absent',
      controller: r.controller ? 'connected' : 'absent',
    };
  }
  return out;
}

// ── WebSocket handler ─────────────────────────────────────────────────────────

wss.on('connection', (ws, req) => {
  let role   = null;   // 'rover' | 'controller'
  let roomId = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); }
    catch { return; }

    // ── 1. JOIN ───────────────────────────────────────────────────────────────
    if (msg.type === 'join') {
      role   = msg.role;    // 'rover' or 'controller'
      roomId = msg.roomId || 'default';

      if (!['rover', 'controller'].includes(role)) {
        send(ws, { type: 'error', message: 'Invalid role. Use rover or controller.' });
        return;
      }

      const room = getOrCreateRoom(roomId);

      // Disconnect any previous occupant with same role
      if (room[role] && room[role] !== ws) {
        send(room[role], { type: 'kicked', message: 'Replaced by new connection.' });
        room[role].terminate();
      }

      room[role] = ws;
      ws._role   = role;
      ws._roomId = roomId;

      send(ws, { type: 'joined', role, roomId });
      console.log(`[${roomId}] ${role} joined`);

      // Notify the peer that we arrived
      const peer = role === 'rover' ? room.controller : room.rover;
      if (peer) {
        send(peer, { type: 'peer_joined', peer: role });
        send(ws,   { type: 'peer_joined', peer: role === 'rover' ? 'controller' : 'rover' });
      }
      return;
    }

    // All subsequent messages require an established role
    if (!role || !roomId) {
      send(ws, { type: 'error', message: 'Send a join message first.' });
      return;
    }

    const room = rooms[roomId];
    if (!room) return;
    const peer = role === 'rover' ? room.controller : room.rover;

    // ── 2. WEBRTC SIGNALING ───────────────────────────────────────────────────
    // Just forward offer / answer / ice_candidate to the peer unchanged
    if (['offer', 'answer', 'ice_candidate'].includes(msg.type)) {
      send(peer, msg);
      return;
    }

    // ── 3. DRIVE COMMANDS (controller → rover) ────────────────────────────────
    // { type: 'cmd', cmd: 'forward'|'back'|'left'|'right'|'stop', speed: 0-255 }
    if (msg.type === 'cmd' && role === 'controller') {
      send(peer, msg);
      return;
    }

    // ── 4. STATUS / TELEMETRY (rover → controller) ────────────────────────────
    // { type: 'telemetry', battery: 87, rssi: -62 }
    if (msg.type === 'telemetry' && role === 'rover') {
      send(peer, msg);
      return;
    }

    // ── 5. PING / PONG ────────────────────────────────────────────────────────
    if (msg.type === 'ping') {
      send(ws, { type: 'pong', ts: Date.now() });
      return;
    }
  });

  ws.on('close', () => {
    if (!role || !roomId) return;
    const room = rooms[roomId];
    if (!room) return;

    if (room[role] === ws) {
      room[role] = null;
      console.log(`[${roomId}] ${role} disconnected`);

      // Notify peer
      const peer = role === 'rover' ? room.controller : room.rover;
      send(peer, { type: 'peer_left', peer: role });

      // Clean up empty rooms
      if (!room.rover && !room.controller) {
        delete rooms[roomId];
        console.log(`[${roomId}] room removed`);
      }
    }
  });

  ws.on('error', (err) => console.error('ws error:', err.message));
});

// ── HTTP status dashboard ─────────────────────────────────────────────────────

app.get('/', (req, res) => {
  const status = roomStatus();
  const rows = Object.entries(status).map(([id, s]) => `
    <tr>
      <td>${id}</td>
      <td class="${s.rover === 'connected' ? 'on' : 'off'}">${s.rover}</td>
      <td class="${s.controller === 'connected' ? 'on' : 'off'}">${s.controller}</td>
    </tr>`).join('') || '<tr><td colspan="3">No active rooms</td></tr>';

  res.send(`<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Rover Server</title>
  <meta http-equiv="refresh" content="5">
  <style>
    body { font-family: monospace; background: #0f0f0f; color: #ccc; padding: 2rem; }
    h1   { color: #fff; font-size: 1.2rem; margin-bottom: 1rem; }
    table { border-collapse: collapse; width: 100%; max-width: 500px; }
    th, td { padding: 8px 16px; border: 1px solid #333; text-align: left; }
    th   { color: #888; font-size: 0.75rem; text-transform: uppercase; }
    .on  { color: #4ade80; }
    .off { color: #666; }
    .ws  { margin-top: 1rem; font-size: 0.75rem; color: #555; }
  </style>
</head>
<body>
  <h1>🤖 Rover Relay Server</h1>
  <table>
    <thead><tr><th>Room</th><th>Rover</th><th>Controller</th></tr></thead>
    <tbody>${rows}</tbody>
  </table>
  <p class="ws">WebSocket endpoint: <code>ws://&lt;host&gt;:${PORT}/ws</code></p>
  <p class="ws">Auto-refreshes every 5 s</p>
</body>
</html>`);
});

app.get('/status', (req, res) => res.json(roomStatus()));

// ── Start ─────────────────────────────────────────────────────────────────────

server.listen(PORT, () => {
  console.log(`Rover relay server running on port ${PORT}`);
  console.log(`Dashboard: http://localhost:${PORT}`);
  console.log(`WebSocket: ws://localhost:${PORT}/ws`);
});
