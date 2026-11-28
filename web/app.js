'use strict';

const STATUS = document.getElementById('status');
const VIDEOS = document.getElementById('videos');

let ws = null;
let pc = null;
let localStream = null;
let roomName = null;

function setStatus(text) {
  STATUS.textContent = text;
}

// Resolve when ICE gathering has finished (non-trickle signaling).
function gatherComplete(peer) {
  return new Promise((resolve) => {
    if (pc && pc.iceGatheringState === 'complete') return resolve();
    const onChange = () => {
      if (peer.iceGatheringState === 'complete') {
        peer.removeEventListener('icegatheringstatechange', onChange);
        resolve();
      }
    };
    peer.addEventListener('icegatheringstatechange', onChange);
    setTimeout(resolve, 2000); // safety fallback
  });
}

async function join() {
  const btn = document.getElementById('joinBtn');
  btn.disabled = true;
  roomName = document.getElementById('room').value || 'lobby';

  ws = new WebSocket(`ws://${location.host}/ws`);

  ws.onmessage = onSignal;
  ws.onclose = () => setStatus('Signaling disconnected');
  await new Promise((res) => (ws.onopen = res));

  pc = new RTCPeerConnection({
    iceServers: [{ urls: 'stun:stun.l.google.com:19302' }],
  });

  pc.ontrack = (e) => attachStream(e.streams[0]);
  pc.onicecandidate = (e) => {
    if (e.candidate) {
      ws.send(JSON.stringify({ event: 'candidate', candidate: e.candidate.toJSON() }));
    }
  };
  pc.onconnectionstatechange = () => setStatus(`Peer connection: ${pc.connectionState}`);

  // Publish camera + microphone.
  localStream = await navigator.mediaDevices.getUserMedia({ video: true, audio: true });
  const localVideo = attachStream(localStream, 'local');
  localVideo.muted = true;

  localStream.getTracks().forEach((track) => pc.addTrack(track, localStream));

  // Initial offer (after ICE gathering, non-trickle).
  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  await gatherComplete(pc);
  ws.send(JSON.stringify({ event: 'offer', sdp: pc.localDescription }));

  setStatus(`Joined room "${roomName}" — publishing...`);
}

async function onSignal(e) {
  const msg = JSON.parse(e.data);
  switch (msg.event) {
    case 'joined':
      setStatus(`Joined room "${msg.room}" as ${msg.id}`);
      break;

    case 'answer':
      await pc.setRemoteDescription(msg.sdp);
      break;

    case 'offer':
      // Server-initiated renegotiation (someone new published a track).
      await pc.setRemoteDescription(msg.sdp);
      {
        const answer = await pc.createAnswer();
        await pc.setLocalDescription(answer);
        await gatherComplete(pc);
        ws.send(JSON.stringify({ event: 'answer', sdp: pc.localDescription }));
      }
      break;

    case 'candidate':
      try {
        await pc.addIceCandidate(msg.candidate);
      } catch (err) {
        // Duplicates from non-trickle SDP are harmless.
      }
      break;
  }
}

function attachStream(stream, id) {
  const key = id ? `local` : `remote-${stream.id}`;
  let video = document.getElementById(key);
  if (!video) {
    video = document.createElement('video');
    video.id = key;
    video.autoplay = true;
    video.playsInline = true;
    VIDEOS.appendChild(video);
  }
  video.srcObject = stream;
  return video;
}
