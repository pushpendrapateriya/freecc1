const http = require('http');
const fs = require('fs');
const path = require('path');
const url = require('url');

const PORT = process.env.PORT || 3000;

// Rooms Map: roomName -> Array of peers: { peerId, res }
const rooms = new Map();

const server = http.createServer((req, res) => {
  const parsedUrl = url.parse(req.url, true);
  const pathname = parsedUrl.pathname;

  // Serve Static Files
  if (req.method === 'GET') {
    let filePath = '';
    let contentType = 'text/html';

    if (pathname === '/' || pathname === '/index.html') {
      filePath = path.join(__dirname, 'public', 'index.html');
      contentType = 'text/html';
    } else if (pathname === '/style.css') {
      filePath = path.join(__dirname, 'public', 'style.css');
      contentType = 'text/css';
    } else if (pathname === '/client.js') {
      filePath = path.join(__dirname, 'public', 'client.js');
      contentType = 'application/javascript';
    }

    if (filePath) {
      fs.readFile(filePath, (err, content) => {
        if (err) {
          res.writeHead(500, { 'Content-Type': 'text/plain' });
          res.end('Internal Server Error');
        } else {
          res.writeHead(200, { 'Content-Type': contentType });
          res.end(content);
        }
      });
      return;
    }
  }

  // SSE Signaling Endpoint
  if (req.method === 'GET' && pathname === '/sse') {
    const roomName = parsedUrl.query.room;
    const peerId = parsedUrl.query.peer;

    if (!roomName || !peerId) {
      res.writeHead(400, { 'Content-Type': 'text/plain' });
      res.end('Missing room or peer parameter');
      return;
    }

    let roomPeers = rooms.get(roomName) || [];

    // Check capacity
    if (roomPeers.length >= 2) {
      // Room is full
      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive',
        'Access-Control-Allow-Origin': '*'
      });
      res.write(`event: room-full\ndata: ${JSON.stringify({ room: roomName })}\n\n`);
      res.end();
      return;
    }

    // Set up SSE headers for active peer
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'Access-Control-Allow-Origin': '*'
    });
    res.write('\n'); // Initial padding for connection setup

    // Add peer to the room list
    const peerObj = { peerId, res };
    roomPeers.push(peerObj);
    rooms.set(roomName, roomPeers);

    console.log(`Peer ${peerId} joined room: "${roomName}". Total peers in room: ${roomPeers.length}`);

    // If we now have two peers, notify both of each other's presence
    if (roomPeers.length === 2) {
      const firstPeer = roomPeers[0];
      const secondPeer = roomPeers[1];

      // Send peer-joined to the first peer (so it initiates the WebRTC offer)
      firstPeer.res.write(`event: peer-joined\ndata: ${JSON.stringify({ peerId: secondPeer.peerId })}\n\n`);
      // Send init to the second peer (to save its state about the remote peer ID)
      secondPeer.res.write(`event: init\ndata: ${JSON.stringify({ peerId: firstPeer.peerId })}\n\n`);
    }

    // Keep-alive heartbeat to prevent timeouts
    const keepAliveInterval = setInterval(() => {
      res.write(': keepalive\n\n');
    }, 15000);

    req.on('close', () => {
      clearInterval(keepAliveInterval);
      console.log(`Peer ${peerId} disconnected from room: "${roomName}"`);
      
      let currentPeers = rooms.get(roomName) || [];
      currentPeers = currentPeers.filter(p => p.peerId !== peerId);
      
      if (currentPeers.length === 0) {
        rooms.delete(roomName);
        console.log(`Room "${roomName}" is now empty and deleted`);
      } else {
        rooms.set(roomName, currentPeers);
        // Notify the remaining peer that they are alone
        const remainingPeer = currentPeers[0];
        remainingPeer.res.write(`event: peer-disconnected\ndata: ${JSON.stringify({ peerId })}\n\n`);
      }
    });
    return;
  }

  // POST Signaling Message Endpoint
  if (req.method === 'POST' && pathname === '/message') {
    let body = '';
    req.on('data', chunk => {
      body += chunk.toString();
    });
    req.on('end', () => {
      try {
        const msg = JSON.parse(body);
        const { room, target } = msg;

        const roomPeers = rooms.get(room) || [];
        const targetPeer = roomPeers.find(p => p.peerId === target);

        if (targetPeer) {
          targetPeer.res.write(`event: signal\ndata: ${body}\n\n`);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ success: true }));
        } else {
          res.writeHead(404, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ success: false, error: 'Target peer not found' }));
        }
      } catch (err) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ success: false, error: 'Invalid JSON body' }));
      }
    });
    return;
  }

  // Not Found
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not Found');
});

server.listen(PORT, () => {
  console.log(`P2P Video Chat Signaling Server listening on port ${PORT}`);
});
