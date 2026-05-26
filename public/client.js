// WebRTC Client implementation using Server-Sent Events (SSE) for signaling

let localStream = null;
let peerConnection = null;
let roomName = null;
let peerId = 'peer-' + Math.random().toString(36).substring(2, 15);
let eventSource = null;
let remotePeerId = null;

// Configuration for RTCPeerConnection (public Google STUN servers)
const configuration = {
  iceServers: [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun2.l.google.com:19302' }
  ]
};

// UI Elements
const errorOverlay = document.getElementById('errorOverlay');
const appContainer = document.getElementById('appContainer');
const roomBadgeContainer = document.getElementById('roomBadgeContainer');
const roomNameBadge = document.getElementById('roomNameBadge');
const localVideo = document.getElementById('localVideo');
const remoteVideo = document.getElementById('remoteVideo');
const remoteVideoContainer = document.getElementById('remoteVideoContainer');

const toggleMicBtn = document.getElementById('toggleMic');
const toggleCamBtn = document.getElementById('toggleCam');
const leaveRoomBtn = document.getElementById('leaveRoom');

const localAudioIndicator = document.getElementById('localAudioIndicator');
const localVideoIndicator = document.getElementById('localVideoIndicator');
const remoteAudioIndicator = document.getElementById('remoteAudioIndicator');
const remoteVideoIndicator = document.getElementById('remoteVideoIndicator');

// 1. Initial Prompt for Microphone & Camera Access
async function initMedia() {
  try {
    localStream = await navigator.mediaDevices.getUserMedia({ video: true, audio: true });
    localVideo.srcObject = localStream;
  } catch (error) {
    console.error('Error obtaining media access:', error);
    showPermissionError();
    throw error;
  }
}

function showPermissionError() {
  errorOverlay.classList.remove('hidden');
  appContainer.classList.add('blur-bg');
}

// 2. Loop prompt for room name validation
function askForRoomName() {
  let name = null;
  while (!name) {
    const input = window.prompt("Please type in a room name to join or create:");
    if (input === null) {
      // User cancelled
      continue;
    }
    const trimmed = input.trim();
    if (trimmed.length > 0) {
      name = trimmed;
    }
  }
  roomName = name;
  roomNameBadge.textContent = roomName;
  roomBadgeContainer.classList.remove('hidden');
}

// 3. Connect to signaling server via SSE
function connectToSignaling() {
  const sseUrl = `/sse?room=${encodeURIComponent(roomName)}&peer=${encodeURIComponent(peerId)}`;
  eventSource = new EventSource(sseUrl);

  eventSource.addEventListener('room-full', (event) => {
    window.alert(`The room "${roomName}" is full. Please enter another room name.`);
    eventSource.close();
    eventSource = null;
    askForRoomName();
    connectToSignaling();
  });

  // Fired when this peer joins and someone else is already there
  eventSource.addEventListener('init', (event) => {
    const data = JSON.parse(event.data);
    remotePeerId = data.peerId;
    console.log(`Initial peer already in room: ${remotePeerId}`);
    // Wait for the initiator (the existing peer) to offer.
  });

  // Fired on the existing peer when a new peer joins
  eventSource.addEventListener('peer-joined', async (event) => {
    const data = JSON.parse(event.data);
    const newPeerId = data.peerId;
    console.log(`New peer joined: ${newPeerId}. Starting connection...`);
    
    // We are the initiator because we were already in the room.
    await setupRTCPeerConnection(newPeerId, true);
  });

  eventSource.addEventListener('peer-disconnected', (event) => {
    const data = JSON.parse(event.data);
    console.log(`Peer disconnected: ${data.peerId}`);
    cleanupPeerConnection();
  });

  eventSource.addEventListener('signal', async (event) => {
    const msg = JSON.parse(event.data);
    await handleSignalingMessage(msg);
  });

  eventSource.onerror = (err) => {
    console.error('SSE connection error. Retrying...', err);
  };
}

// 4. Set up WebRTC Peer Connection
async function setupRTCPeerConnection(targetPeerId, isInitiator) {
  if (peerConnection) {
    peerConnection.close();
  }
  
  remotePeerId = targetPeerId;
  peerConnection = new RTCPeerConnection(configuration);

  // Add local media tracks
  if (localStream) {
    localStream.getTracks().forEach(track => {
      peerConnection.addTrack(track, localStream);
    });
  }

  // ICE Candidate exchange
  peerConnection.onicecandidate = (event) => {
    if (event.candidate) {
      sendSignal({
        room: roomName,
        sender: peerId,
        target: targetPeerId,
        type: 'candidate',
        candidate: event.candidate
      });
    }
  };

  // Remote Stream received
  peerConnection.ontrack = (event) => {
    console.log('Received remote track', event.streams[0]);
    if (remoteVideo.srcObject !== event.streams[0]) {
      remoteVideo.srcObject = event.streams[0];
      remoteVideoContainer.classList.add('active');
    }
  };

  // Handle connection state changes
  peerConnection.onconnectionstatechange = () => {
    console.log(`Connection state: ${peerConnection.connectionState}`);
    if (peerConnection.connectionState === 'disconnected' || 
        peerConnection.connectionState === 'failed' || 
        peerConnection.connectionState === 'closed') {
      cleanupPeerConnection();
    }
  };

  if (isInitiator) {
    try {
      const offer = await peerConnection.createOffer();
      await peerConnection.setLocalDescription(offer);
      sendSignal({
        room: roomName,
        sender: peerId,
        target: targetPeerId,
        type: 'offer',
        sdp: offer.sdp
      });
    } catch (err) {
      console.error('Failed to create offer:', err);
    }
  }
}

// 5. Handle incoming signaling messages
async function handleSignalingMessage(msg) {
  const { sender, type } = msg;

  if (type === 'offer') {
    console.log('Received offer from:', sender);
    await setupRTCPeerConnection(sender, false);
    await peerConnection.setRemoteDescription(new RTCSessionDescription({ type: 'offer', sdp: msg.sdp }));
    
    try {
      const answer = await peerConnection.createAnswer();
      await peerConnection.setLocalDescription(answer);
      sendSignal({
        room: roomName,
        sender: peerId,
        target: sender,
        type: 'answer',
        sdp: answer.sdp
      });
    } catch (err) {
      console.error('Failed to create answer:', err);
    }
  } else if (type === 'answer') {
    console.log('Received answer from:', sender);
    if (peerConnection) {
      await peerConnection.setRemoteDescription(new RTCSessionDescription({ type: 'answer', sdp: msg.sdp }));
    }
  } else if (type === 'candidate') {
    console.log('Received ICE candidate from:', sender);
    if (peerConnection && msg.candidate) {
      try {
        await peerConnection.addIceCandidate(new RTCIceCandidate(msg.candidate));
      } catch (err) {
        console.error('Error adding ICE candidate:', err);
      }
    }
  }
}

// Helper to send message via HTTP POST
async function sendSignal(msg) {
  try {
    await fetch('/message', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(msg)
    });
  } catch (err) {
    console.error('Error posting signaling message:', err);
  }
}

// Clean up peer connection on remote disconnect
function cleanupPeerConnection() {
  console.log('Cleaning up peer connection...');
  if (peerConnection) {
    peerConnection.close();
    peerConnection = null;
  }
  remotePeerId = null;
  remoteVideo.srcObject = null;
  remoteVideoContainer.classList.remove('active');
}

// Toggle media tracks
function setupControlListeners() {
  toggleMicBtn.addEventListener('click', () => {
    if (localStream) {
      const audioTrack = localStream.getAudioTracks()[0];
      if (audioTrack) {
        audioTrack.enabled = !audioTrack.enabled;
        toggleMicBtn.classList.toggle('disabled', !audioTrack.enabled);
        localAudioIndicator.classList.toggle('active', audioTrack.enabled);
        console.log(`Audio track: ${audioTrack.enabled ? 'Enabled' : 'Disabled'}`);
      }
    }
  });

  toggleCamBtn.addEventListener('click', () => {
    if (localStream) {
      const videoTrack = localStream.getVideoTracks()[0];
      if (videoTrack) {
        videoTrack.enabled = !videoTrack.enabled;
        toggleCamBtn.classList.toggle('disabled', !videoTrack.enabled);
        localVideoIndicator.classList.toggle('active', videoTrack.enabled);
        console.log(`Video track: ${videoTrack.enabled ? 'Enabled' : 'Disabled'}`);
      }
    }
  });

  leaveRoomBtn.addEventListener('click', () => {
    if (eventSource) {
      eventSource.close();
      eventSource = null;
    }
    cleanupPeerConnection();
    roomBadgeContainer.classList.add('hidden');
    // Ask for a new room name and reconnect
    askForRoomName();
    connectToSignaling();
  });
}

// Run flow
async function main() {
  try {
    await initMedia();
    askForRoomName();
    connectToSignaling();
    setupControlListeners();
  } catch (err) {
    // Permission error display is handled in initMedia
    console.error('App init failed:', err);
  }
}

window.addEventListener('DOMContentLoaded', main);
