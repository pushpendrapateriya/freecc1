const http = require('http');

const PORT = 3000;
const BASE_URL = `http://localhost:${PORT}`;

// Helper to make HTTP GET
function httpGet(path) {
  return new Promise((resolve, reject) => {
    http.get(`${BASE_URL}${path}`, (res) => {
      let data = '';
      res.on('data', chunk => data += chunk);
      res.on('end', () => resolve({ status: res.statusCode, body: data, headers: res.headers }));
    }).on('error', reject);
  });
}

// Helper to make HTTP POST
function httpPost(path, body) {
  return new Promise((resolve, reject) => {
    const postData = JSON.stringify(body);
    const req = http.request(`${BASE_URL}${path}`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(postData)
      }
    }, (res) => {
      let data = '';
      res.on('data', chunk => data += chunk);
      res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(data) }));
    });
    req.on('error', reject);
    req.write(postData);
    req.end();
  });
}

// Helper to establish SSE connection
function connectSSE(room, peer, onEvent) {
  return new Promise((resolve, reject) => {
    const req = http.get(`${BASE_URL}/sse?room=${encodeURIComponent(room)}&peer=${encodeURIComponent(peer)}`, (res) => {
      if (res.statusCode !== 200) {
        reject(new Error(`Failed to connect: ${res.statusCode}`));
        return;
      }

      let buffer = '';
      let currentEvent = null;

      res.on('data', (chunk) => {
        buffer += chunk.toString();
        const lines = buffer.split('\n');
        buffer = lines.pop(); // save incomplete line

        for (const line of lines) {
          const trimmed = line.trim();
          if (trimmed.startsWith('event:')) {
            currentEvent = trimmed.substring(6).trim();
          } else if (trimmed.startsWith('data:')) {
            const dataStr = trimmed.substring(5).trim();
            try {
              const data = JSON.parse(dataStr);
              onEvent(currentEvent, data);
            } catch (e) {
              console.error('Failed to parse SSE data:', dataStr, e);
            }
            currentEvent = null;
          }
        }
      });

      resolve({ req, res });
    });
    req.on('error', reject);
  });
}

async function runTests() {
  console.log('--- STARTING SIGNALING SERVER INTEGRATION TESTS ---');

  try {
    // Test 1: Static Files serving
    console.log('Test 1: Serving static files...');
    const indexRes = await httpGet('/');
    if (indexRes.status !== 200 || !indexRes.body.includes('<title>P2P Secure Video Chat</title>')) {
      throw new Error('Index page failed to load correctly');
    }
    console.log('✓ Index page served successfully');

    const clientRes = await httpGet('/client.js');
    if (clientRes.status !== 200 || !clientRes.body.includes('initMedia')) {
      throw new Error('client.js failed to load correctly');
    }
    console.log('✓ client.js served successfully');

    // Test 2: Room Join & Notification Flow
    console.log('\nTest 2: Establishing SSE peer connections...');
    const room = 'room-' + Math.random().toString(36).substring(2, 7);
    const peerA = 'peer-A';
    const peerB = 'peer-B';
    const peerC = 'peer-C';

    const eventsA = [];
    const eventsB = [];
    const eventsC = [];

    // Connect Peer A
    const connA = await connectSSE(room, peerA, (event, data) => {
      console.log(`[Peer A] Event: ${event}, Data:`, data);
      eventsA.push({ event, data });
    });
    console.log('✓ Peer A connected to SSE');

    // Connect Peer B
    const connB = await connectSSE(room, peerB, (event, data) => {
      console.log(`[Peer B] Event: ${event}, Data:`, data);
      eventsB.push({ event, data });
    });
    console.log('✓ Peer B connected to SSE');

    // Wait a brief moment for events to propagate
    await new Promise(r => setTimeout(r, 100));

    // Verify Peer A received 'peer-joined' (B)
    const joinEvent = eventsA.find(e => e.event === 'peer-joined');
    if (!joinEvent || joinEvent.data.peerId !== peerB) {
      throw new Error('Peer A did not receive peer-joined event for Peer B');
    }
    console.log('✓ Peer A received peer-joined event for Peer B');

    // Verify Peer B received 'init' (A)
    const initEvent = eventsB.find(e => e.event === 'init');
    if (!initEvent || initEvent.data.peerId !== peerA) {
      throw new Error('Peer B did not receive init event for Peer A');
    }
    console.log('✓ Peer B received init event for Peer A');

    // Test 3: Capacity Limit (Room Full)
    console.log('\nTest 3: Checking room full capacity (3rd peer joins)...');
    let roomFullReceived = false;
    const connC = await connectSSE(room, peerC, (event, data) => {
      console.log(`[Peer C] Event: ${event}, Data:`, data);
      if (event === 'room-full') {
        roomFullReceived = true;
      }
    });

    await new Promise(r => setTimeout(r, 100));
    if (!roomFullReceived) {
      throw new Error('Peer C did not receive room-full event');
    }
    console.log('✓ Peer C received room-full event correctly');

    // Test 4: Signaling Message Exchange
    console.log('\nTest 4: Sending signaling messages...');
    const offerMessage = {
      room,
      sender: peerA,
      target: peerB,
      type: 'offer',
      sdp: 'dummy-sdp-offer'
    };

    const postRes = await httpPost('/message', offerMessage);
    if (postRes.status !== 200 || !postRes.body.success) {
      throw new Error('Failed to post signaling message');
    }

    await new Promise(r => setTimeout(r, 100));
    const signalEvent = eventsB.find(e => e.event === 'signal');
    if (!signalEvent || signalEvent.data.sdp !== 'dummy-sdp-offer') {
      throw new Error('Peer B did not receive signaling message from Peer A');
    }
    console.log('✓ Peer B received signaling message from Peer A successfully');

    // Test 5: Reconnection Flow (Disconnect & Reconnect)
    console.log('\nTest 5: Testing disconnection & reconnection...');
    // Disconnect Peer B
    connB.req.destroy();
    console.log('Peer B disconnected.');

    await new Promise(r => setTimeout(r, 100));
    const disconnectEvent = eventsA.find(e => e.event === 'peer-disconnected');
    if (!disconnectEvent || disconnectEvent.data.peerId !== peerB) {
      throw new Error('Peer A did not receive peer-disconnected event for Peer B');
    }
    console.log('✓ Peer A received peer-disconnected event for Peer B');

    // Reconnect Peer B (simulating client reconnect)
    eventsB.length = 0; // Clear events for B
    const connB2 = await connectSSE(room, peerB, (event, data) => {
      console.log(`[Peer B-Reconnected] Event: ${event}, Data:`, data);
      eventsB.push({ event, data });
    });
    console.log('✓ Peer B reconnected to SSE');

    await new Promise(r => setTimeout(r, 100));

    // Verify Peer A received a new 'peer-joined' event for B
    const newJoinEvent = eventsA.filter(e => e.event === 'peer-joined').pop();
    if (!newJoinEvent || newJoinEvent.data.peerId !== peerB) {
      throw new Error('Peer A did not receive peer-joined event on B reconnection');
    }
    console.log('✓ Peer A received new peer-joined event on B reconnection');

    // Clean up
    connA.req.destroy();
    connB2.req.destroy();

    console.log('\n--- ALL SIGNALING TESTS PASSED SUCCESSFULLY! ---');
    process.exit(0);

  } catch (error) {
    console.error('\n❌ TEST FAILED:', error.message);
    process.exit(1);
  }
}

// Wait a second for the server to be ready
setTimeout(runTests, 1000);
