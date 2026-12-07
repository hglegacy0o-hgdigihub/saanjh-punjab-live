const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

app.use(express.static(path.join(__dirname, 'public')));

// --- Ephemeral In-Memory State (No IP/Location Tracking, No Chat Logs) ---
const queues = { video: [], text: [] };
const activePairs = new Map(); // socketId -> { partnerId, roomId, mode }
const users = new Map();       // socketId -> { nickname, district, region, targetRegion, currentGroupRoom }

// Default Punjab Group Rooms
const rooms = new Map([
  ['ludhiana-hangout', { id: 'ludhiana-hangout', name: 'Ludhiana Hangout', region: 'Malwa', desc: 'Malwa vibes, food, and daily chill chat', default: true, members: new Set() }],
  ['amritsar-adda', { id: 'amritsar-adda', name: 'Amritsar Adda', region: 'Majha', desc: 'Majha crew, culture, and evening talks', default: true, members: new Set() }],
  ['chandigarh-mohali', { id: 'chandigarh-mohali', name: 'Chandigarh & Mohali', region: 'Tricity', desc: 'Tricity students, techies, and weekend plans', default: true, members: new Set() }],
  ['doaba-connect', { id: 'doaba-connect', name: 'Jalandhar & Doaba', region: 'Doaba', desc: 'Doaba gang, IELTS, abroad & local talk', default: true, members: new Set() }],
  ['punjabi-music', { id: 'punjabi-music', name: 'Punjabi Music & Bhangra', region: 'All Punjab', desc: 'Drop your favorite tracks, singers & beats', default: true, members: new Set() }],
  ['late-night-gappe', { id: 'late-night-gappe', name: 'Late Night Gappe', region: 'All Punjab', desc: 'Chaa, shayari, and midnight conversations', default: true, members: new Set() }]
]);

function getRoomsSummary() {
  return Array.from(rooms.values()).map((r) => ({
    id: r.id,
    name: r.name,
    region: r.region,
    desc: r.desc,
    count: r.members.size
  }));
}

function broadcastGlobalStats() {
  io.emit('stats_update', {
    onlineCount: users.size,
    rooms: getRoomsSummary()
  });
}

function removeFromQueues(socketId) {
  queues.video = queues.video.filter((id) => id !== socketId);
  queues.text = queues.text.filter((id) => id !== socketId);
}

function leaveGroupRoom(socket) {
  const u = users.get(socket.id);
  if (!u || !u.currentGroupRoom) return;
  const room = rooms.get(u.currentGroupRoom);
  if (room) {
    room.members.delete(socket.id);
    socket.leave(`group_${room.id}`);
    io.to(`group_${room.id}`).emit('room_system', {
      text: `${u.nickname} (${u.district}) left the room.`,
      count: room.members.size
    });
    if (!room.default && room.members.size === 0) {
      rooms.delete(room.id);
    }
  }
  u.currentGroupRoom = null;
}

function leaveCurrentPair(socket, notifyPartner = true) {
  const pair = activePairs.get(socket.id);
  if (!pair) return;

  const { partnerId, roomId } = pair;
  activePairs.delete(socket.id);
  activePairs.delete(partnerId);
  socket.leave(roomId);

  const partnerSocket = io.sockets.sockets.get(partnerId);
  if (partnerSocket) {
    partnerSocket.leave(roomId);
    if (notifyPartner) {
      partnerSocket.emit('partner_left', { reason: 'Partner skipped or disconnected.' });
    }
  }
}

function isRegionCompatible(a, b) {
  const aOk = a.targetRegion === 'All' || a.targetRegion === b.region;
  const bOk = b.targetRegion === 'All' || b.targetRegion === a.region;
  return aOk && bOk;
}

function tryMatch(socket, mode) {
  const me = users.get(socket.id);
  if (!me) return;

  const queue = queues[mode];
  let matchIndex = -1;

  for (let i = 0; i < queue.length; i++) {
    const cid = queue[i];
    if (cid === socket.id) continue;
    const cSock = io.sockets.sockets.get(cid);
    const cUser = users.get(cid);
    if (!cSock || !cUser) {
      queue.splice(i, 1);
      i--;
      continue;
    }
    if (isRegionCompatible(me, cUser)) {
      matchIndex = i;
      break;
    }
  }

  if (matchIndex !== -1) {
    const partnerId = queue.splice(matchIndex, 1)[0];
    const partnerSocket = io.sockets.sockets.get(partnerId);
    const partner = users.get(partnerId);
    const roomId = `pair_${socket.id}_${partnerId}`;

    socket.join(roomId);
    partnerSocket.join(roomId);
    activePairs.set(socket.id, { partnerId, roomId, mode });
    activePairs.set(partnerId, { partnerId: socket.id, roomId, mode });

    socket.emit('matched', {
      roomId,
      initiator: true,
      partner: { nickname: partner.nickname, district: partner.district, region: partner.region }
    });
    partnerSocket.emit('matched', {
      roomId,
      initiator: false,
      partner: { nickname: me.nickname, district: me.district, region: me.region }
    });
  } else {
    if (!queue.includes(socket.id)) queue.push(socket.id);
    socket.emit('waiting');
  }
}

io.on('connection', (socket) => {
  users.set(socket.id, {
    nickname: 'Guest',
    district: 'Punjab',
    region: 'Malwa',
    targetRegion: 'All',
    currentGroupRoom: null
  });
  broadcastGlobalStats();

  // --- 1-on-1 Random Matching ---
  socket.on('find_match', (payload) => {
    const u = users.get(socket.id);
    if (!u) return;
    const mode = payload.mode === 'text' ? 'text' : 'video';
    leaveGroupRoom(socket);
    leaveCurrentPair(socket, true);
    removeFromQueues(socket.id);

    u.nickname = String(payload.nickname || 'Punjabi Friend').trim().slice(0, 20) || 'Punjabi Friend';
    u.district = String(payload.district || 'Punjab').slice(0, 30);
    u.region = String(payload.region || 'Malwa').slice(0, 20);
    u.targetRegion = String(payload.targetRegion || 'All');

    tryMatch(socket, mode);
    broadcastGlobalStats();
  });

  socket.on('stop_match', () => {
    removeFromQueues(socket.id);
    leaveCurrentPair(socket, true);
    broadcastGlobalStats();
  });

  socket.on('chat_message', ({ text }) => {
    const pair = activePairs.get(socket.id);
    if (!pair || typeof text !== 'string') return;
    const clean = text.trim().slice(0, 500);
    if (!clean) return;
    io.to(pair.partnerId).emit('chat_message', { text: clean });
  });

  // WebRTC Signaling (Direct Peer-to-Peer)
  socket.on('webrtc_offer', ({ sdp }) => {
    const pair = activePairs.get(socket.id);
    if (pair) io.to(pair.partnerId).emit('webrtc_offer', { sdp });
  });

  socket.on('webrtc_answer', ({ sdp }) => {
    const pair = activePairs.get(socket.id);
    if (pair) io.to(pair.partnerId).emit('webrtc_answer', { sdp });
  });

  socket.on('webrtc_ice', ({ candidate }) => {
    const pair = activePairs.get(socket.id);
    if (pair) io.to(pair.partnerId).emit('webrtc_ice', { candidate });
  });

  socket.on('report_partner', () => {
    leaveCurrentPair(socket, true);
  });

  // --- Group Rooms ---
  socket.on('create_room', ({ name, region, desc }) => {
    const cleanName = String(name || '').trim().slice(0, 32);
    if (!cleanName) return;
    const id = 'custom_' + Date.now().toString(36);
    rooms.set(id, {
      id,
      name: cleanName,
      region: String(region || 'All Punjab').slice(0, 20),
      desc: String(desc || 'Custom Punjab hangout room').trim().slice(0, 80),
      default: false,
      members: new Set()
    });
    broadcastGlobalStats();
    socket.emit('room_created', { roomId: id });
  });

  socket.on('join_room', ({ roomId, nickname, district, region }) => {
    const u = users.get(socket.id);
    const room = rooms.get(roomId);
    if (!u || !room) return;

    removeFromQueues(socket.id);
    leaveCurrentPair(socket, true);
    leaveGroupRoom(socket);

    u.nickname = String(nickname || 'Guest').trim().slice(0, 20) || 'Guest';
    u.district = String(district || 'Punjab').slice(0, 30);
    u.region = String(region || 'Malwa').slice(0, 20);
    u.currentGroupRoom = room.id;

    room.members.add(socket.id);
    socket.join(`group_${room.id}`);

    socket.emit('room_joined', {
      room: { id: room.id, name: room.name, region: room.region, desc: room.desc, count: room.members.size }
    });
    io.to(`group_${room.id}`).emit('room_system', {
      text: `${u.nickname} from ${u.district} joined the room.`,
      count: room.members.size
    });
    broadcastGlobalStats();
  });

  socket.on('leave_room', () => {
    leaveGroupRoom(socket);
    broadcastGlobalStats();
  });

  socket.on('room_message', ({ text }) => {
    const u = users.get(socket.id);
    if (!u || !u.currentGroupRoom || typeof text !== 'string') return;
    const clean = text.trim().slice(0, 500);
    if (!clean) return;
    io.to(`group_${u.currentGroupRoom}`).emit('room_message', {
      senderId: socket.id,
      nickname: u.nickname,
      district: u.district,
      text: clean,
      time: new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
    });
  });

  socket.on('disconnect', () => {
    removeFromQueues(socket.id);
    leaveCurrentPair(socket, true);
    leaveGroupRoom(socket);
    users.delete(socket.id);
    broadcastGlobalStats();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Saanjh (Privacy-First Punjab Live) running on http://localhost:${PORT}`);
});
