export class CallSignalingRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.clients = new Map();
    this.onlineUsers = new Map();
  }

  async fetch(request) {
    const upgradeHeader = request.headers.get("Upgrade");
    if (!upgradeHeader || upgradeHeader.toLowerCase() !== "websocket") {
      return new Response("Expected WebSocket upgrade", { status: 426 });
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    server.accept();
    this.clients.set(server, { socket: server, userId: null });

    server.addEventListener("message", (event) => {
      this.handleMessage(server, event.data);
    });

    const cleanup = () => {
      const info = this.clients.get(server);
      if (info && info.userId) {
        if (this.onlineUsers.get(info.userId) === server) {
          this.onlineUsers.delete(info.userId);
        }
        this.broadcastOnlineUsers();
      }
      this.clients.delete(server);
    };

    server.addEventListener("close", cleanup);
    server.addEventListener("error", cleanup);

    return new Response(null, {
      status: 101,
      webSocket: client,
    });
  }

  sendToSocket(ws, payload) {
    try {
      if (ws && ws.readyState === WebSocket.READY_STATE_OPEN) {
        ws.send(JSON.stringify(payload));
      }
    } catch (_) {}
  }

  broadcastOnlineUsers() {
    const users = Array.from(this.onlineUsers.keys());
    for (const { socket } of this.clients.values()) {
      this.sendToSocket(socket, { type: "online-users", users });
    }
  }

  handleMessage(senderWs, rawData) {
    let msg;
    try {
      msg = JSON.parse(rawData);
    } catch {
      return;
    }

    const senderInfo = this.clients.get(senderWs);
    if (!senderInfo) return;

    switch (msg.type) {
      case "register": {
        const cleanId = String(msg.userId || "").trim();
        if (!cleanId) return;

        const oldWs = this.onlineUsers.get(cleanId);
        if (oldWs && oldWs !== senderWs) {
          try { oldWs.close(1000, "Replaced by new session"); } catch (_) {}
        }

        senderInfo.userId = cleanId;
        this.onlineUsers.set(cleanId, senderWs);
        this.sendToSocket(senderWs, { type: "registered", userId: cleanId });
        this.broadcastOnlineUsers();
        break;
      }

      case "call-user": {
        const targetWs = this.onlineUsers.get(String(msg.toUserId || "").trim());
        if (!targetWs) {
          this.sendToSocket(senderWs, {
            type: "call-error",
            message: "ຜູ້ໃຊ້ປາຍທາງບໍ່ໄດ້ອອນລາຍ ຫຼື ບໍ່ພົບ ID",
          });
          return;
        }

        this.sendToSocket(targetWs, {
          type: "incoming-call",
          fromUserId: senderInfo.userId,
          callerName: msg.callerName || ("ID: " + senderInfo.userId),
          isVideo: Boolean(msg.isVideo),
          offer: msg.offer,
        });
        break;
      }

      case "accept-call": {
        const targetWs = this.onlineUsers.get(String(msg.toUserId || "").trim());
        if (targetWs) {
          this.sendToSocket(targetWs, {
            type: "call-accepted",
            fromUserId: senderInfo.userId,
            answer: msg.answer,
          });
        }
        break;
      }

      case "decline-call": {
        const targetWs = this.onlineUsers.get(String(msg.toUserId || "").trim());
        if (targetWs) {
          this.sendToSocket(targetWs, {
            type: "call-declined",
            fromUserId: senderInfo.userId,
          });
        }
        break;
      }

      case "hangup-call": {
        const targetWs = this.onlineUsers.get(String(msg.toUserId || "").trim());
        if (targetWs) {
          this.sendToSocket(targetWs, {
            type: "call-ended",
            fromUserId: senderInfo.userId,
          });
        }
        break;
      }

      case "ice-candidate": {
        const targetWs = this.onlineUsers.get(String(msg.toUserId || "").trim());
        if (targetWs && msg.candidate) {
          this.sendToSocket(targetWs, {
            type: "ice-candidate",
            fromUserId: senderInfo.userId,
            candidate: msg.candidate,
          });
        }
        break;
      }
    }
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/ws") {
      const id = env.CALL_SIGNALING.idFromName("global-call-room");
      const stub = env.CALL_SIGNALING.get(id);
      return stub.fetch(request);
    }

    return new Response(HTML_PAGE, {
      status: 200,
      headers: { "Content-Type": "text/html; charset=utf-8" },
    });
  },
};

const HTML_PAGE = `<!DOCTYPE html>
<html lang="lo">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Messenger Call (Full Screen)</title>
  <style>
    :root {
      --bg: #0f172a;
      --primary: #0084ff;
      --accept: #22c55e;
      --decline: #ef4444;
      --text: #f8fafc;
      --muted: #94a3b8;
    }
    * { box-sizing: border-box; font-family: "Noto Sans Lao", system-ui, sans-serif; }
    body {
      margin: 0; min-height: 100vh;
      background: radial-gradient(circle at top, #1e293b, var(--bg));
      color: var(--text);
      display: flex; align-items: center; justify-content: center;
      padding: 20px;
    }
    .panel {
      width: 100%; max-width: 540px;
      background: rgba(30, 41, 59, 0.94);
      border: 1px solid rgba(255, 255, 255, 0.08);
      border-radius: 20px; padding: 24px;
      box-shadow: 0 20px 50px rgba(0, 0, 0, 0.45);
    }
    h1 { margin: 0 0 6px; font-size: 1.22rem; }
    .sub { margin: 0 0 18px; font-size: 0.86rem; color: var(--muted); }
    .row { display: flex; gap: 10px; margin-bottom: 12px; flex-wrap: wrap; }
    input {
      flex: 1; min-width: 140px; padding: 11px 14px;
      border-radius: 10px; border: 1px solid rgba(255, 255, 255, 0.14);
      background: #0f172a; color: var(--text); font-size: 0.92rem;
    }
    button {
      border: none; border-radius: 10px; padding: 11px 15px;
      font-size: 0.9rem; font-weight: 600; cursor: pointer;
    }
    button:active { transform: scale(0.97); }
    .btn-primary { background: var(--primary); color: #fff; }
    .btn-green { background: var(--accept); color: #fff; }
    .btn-red { background: var(--decline); color: #fff; }
    .btn-gray { background: #334155; color: var(--text); }
    .box {
      margin-top: 10px; padding: 11px 13px; border-radius: 10px;
      background: rgba(15, 23, 42, 0.75); font-size: 0.85rem;
      color: #e2e8f0; line-height: 1.5;
    }

    /* Incoming Call Modal */
    .call-overlay {
      position: fixed; inset: 0; background: rgba(2, 6, 23, 0.86);
      backdrop-filter: blur(10px); display: none;
      align-items: center; justify-content: center; z-index: 9998; padding: 20px;
    }
    .call-overlay.active { display: flex; }
    .call-card {
      width: 100%; max-width: 360px;
      background: linear-gradient(180deg, #1e293b 0%, #0f172a 100%);
      border: 1px solid rgba(255, 255, 255, 0.12); border-radius: 28px;
      padding: 36px 24px 28px; text-align: center;
    }
    .avatar-wrap { position: relative; width: 100px; height: 100px; margin: 0 auto 20px; }
    .avatar-wrap::before {
      content: ""; position: absolute; inset: -8px; border-radius: 50%;
      border: 3px solid rgba(0, 132, 255, 0.65);
      animation: pulseRing 1.4s infinite ease-out;
    }
    .avatar {
      width: 100%; height: 100%; border-radius: 50%;
      background: linear-gradient(135deg, #0084ff, #38bdf8);
      display: flex; align-items: center; justify-content: center;
      font-size: 2rem; font-weight: 700; color: #fff;
    }
    .caller-name { font-size: 1.25rem; font-weight: 700; margin-bottom: 6px; }
    .call-type { font-size: 0.9rem; color: var(--muted); margin-bottom: 28px; }
    .call-actions { display: flex; justify-content: space-around; gap: 20px; }
    .circle-btn {
      width: 60px; height: 60px; border-radius: 50%;
      display: flex; align-items: center; justify-content: center;
      font-size: 1.35rem; color: #fff; margin: 0 auto 6px;
    }

    /* Full-Screen Active Call View */
    .fullscreen-call {
      position: fixed;
      inset: 0;
      width: 100vw;
      height: 100vh;
      background: #020617;
      display: none;
      z-index: 9999;
      overflow: hidden;
    }
    .fullscreen-call.active {
      display: block;
    }
    #remoteVideo {
      width: 100%;
      height: 100%;
      object-fit: cover;
      background: #020617;
    }
    .audio-placeholder {
      position: absolute;
      inset: 0;
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      background: radial-gradient(circle at center, #1e293b, #020617);
      gap: 14px;
      pointer-events: none;
    }
    .audio-placeholder.hidden {
      display: none;
    }
    .big-avatar {
      width: 120px;
      height: 120px;
      border-radius: 50%;
      background: linear-gradient(135deg, #0084ff, #38bdf8);
      display: flex;
      align-items: center;
      justify-content: center;
      font-size: 2.8rem;
      font-weight: 700;
      color: #fff;
      box-shadow: 0 12px 35px rgba(0, 132, 255, 0.35);
    }
    .pip-card {
      position: absolute;
      top: 20px;
      right: 20px;
      width: 145px;
      height: 205px;
      border-radius: 18px;
      overflow: hidden;
      background: #0f172a;
      border: 2px solid rgba(255, 255, 255, 0.25);
      box-shadow: 0 12px 30px rgba(0, 0, 0, 0.6);
      z-index: 2;
    }
    #localVideo {
      width: 100%;
      height: 100%;
      object-fit: cover;
      transform: scaleX(-1);
    }
    .top-info {
      position: absolute;
      top: 20px;
      left: 20px;
      background: rgba(15, 23, 42, 0.72);
      backdrop-filter: blur(8px);
      padding: 10px 16px;
      border-radius: 14px;
      z-index: 2;
    }
    .peer-title {
      font-size: 1rem;
      font-weight: 700;
    }
    .call-timer {
      font-size: 0.85rem;
      color: #cbd5e1;
      margin-top: 2px;
    }
    .bottom-controls {
      position: absolute;
      bottom: 28px;
      left: 50%;
      transform: translateX(-50%);
      display: flex;
      align-items: center;
      gap: 14px;
      background: rgba(15, 23, 42, 0.78);
      backdrop-filter: blur(12px);
      padding: 14px 20px;
      border-radius: 999px;
      border: 1px solid rgba(255, 255, 255, 0.12);
      z-index: 2;
    }
    .ctrl-btn {
      width: 54px;
      height: 54px;
      border-radius: 50%;
      display: flex;
      align-items: center;
      justify-content: center;
      font-size: 1.25rem;
      color: #fff;
      background: rgba(51, 65, 85, 0.9);
    }
    .ctrl-btn.muted {
      background: #f59e0b;
      color: #0f172a;
    }
    .ctrl-btn.hangup {
      background: var(--decline);
      width: 60px;
      height: 60px;
    }

    @media (max-width: 600px) {
      .pip-card {
        width: 110px;
        height: 155px;
        top: 14px;
        right: 14px;
      }
      .top-info {
        top: 14px;
        left: 14px;
      }
      .bottom-controls {
        bottom: 20px;
        gap: 10px;
        padding: 12px 14px;
      }
      .ctrl-btn {
        width: 48px;
        height: 48px;
        font-size: 1.15rem;
      }
      .ctrl-btn.hangup {
        width: 54px;
        height: 54px;
      }
    }

    @keyframes pulseRing {
      0% { transform: scale(0.95); opacity: 0.9; }
      100% { transform: scale(1.28); opacity: 0; }
    }
  </style>
</head>
<body>
  <div class="panel">
    <h1>Messenger Call (Full-Screen Video)</h1>
    <p class="sub">ເວລາຮັບສາຍຈະເປີດໜ້າສົນທະນາເຕັມຈໍ — ເຫັນໜ້າໝູ່ເຕັມຈໍ ແລະ ໜ້າເຮົາຢູ່ມຸມຈໍ</p>

    <div class="row">
      <input id="myIdInput" placeholder="ID ຂອງຂ້ອຍ (ເຊັ່ນ 1001)" value="1001" />
      <input id="myNameInput" placeholder="ຊື່ສະແດງ" value="ຜູ້ໃຊ້ 1001" />
      <button class="btn-primary" id="btnRegister">ເຂົ້າລະບົບ</button>
    </div>

    <div class="row">
      <input id="targetIdInput" placeholder="ID ປາຍທາງ (ເຊັ່ນ 1002)" value="1002" />
      <button class="btn-green" id="btnCallAudio">📞 ໂທສຽງ</button>
      <button class="btn-primary" id="btnCallVideo">🎥 ໂທວິດີໂອ</button>
    </div>

    <div class="row">
      <button class="btn-gray" id="btnNotiPerm">ອະນຸຍາດ Notification</button>
    </div>

    <div class="box" id="onlineList">ຜູ້ໃຊ້ອອນລາຍ: ກຳລັງເຊື່ອມຕໍ່ WebSocket...</div>
    <div class="box" id="statusBox">ສະຖານະ: ກຳລັງເຊື່ອມຕໍ່ /ws</div>
  </div>

  <!-- Incoming Call Modal -->
  <div class="call-overlay" id="callOverlay">
    <div class="call-card">
      <div class="avatar-wrap">
        <div class="avatar" id="callerInitial">U</div>
      </div>
      <div class="caller-name" id="callerName">ຜູ້ໂທ</div>
      <div class="call-type" id="callType">ກຳລັງໂທເຂົ້າ...</div>
      <div class="call-actions">
        <div>
          <button class="circle-btn btn-red" id="btnDecline">✕</button>
          <div>ປະຕິເສດ</div>
        </div>
        <div>
          <button class="circle-btn btn-green" id="btnAccept">📞</button>
          <div>ຮັບສາຍ</div>
        </div>
      </div>
    </div>
  </div>

  <!-- Full-Screen Active Call Screen -->
  <div class="fullscreen-call" id="fullscreenCall">
    <video id="remoteVideo" autoplay playsinline></video>

    <div class="audio-placeholder" id="audioPlaceholder">
      <div class="big-avatar" id="activePeerInitial">U</div>
      <div id="activeAudioName" style="font-size:1.2rem;font-weight:700;">ກຳລັງສົນທະນາ...</div>
    </div>

    <div class="top-info">
      <div class="peer-title" id="activePeerTitle">ກຳລັງສົນທະນາ</div>
      <div class="call-timer" id="callTimer">00:00</div>
    </div>

    <div class="pip-card" id="pipCard">
      <video id="localVideo" autoplay muted playsinline></video>
    </div>

    <div class="bottom-controls">
      <button class="ctrl-btn" id="btnToggleMic" title="ປິດ/ເປີດໄມ">🎤</button>
      <button class="ctrl-btn" id="btnToggleCam" title="ປິດ/ເປີດກ້ອງ">📷</button>
      <button class="ctrl-btn" id="btnSwitchCam" title="ສະຫຼັບກ້ອງໜ້າ/ຫຼັງ">🔄</button>
      <button class="ctrl-btn hangup" id="btnHangup" title="ວາງສາຍ">📵</button>
    </div>
  </div>

  <script>
    const myIdInput = document.getElementById("myIdInput");
    const myNameInput = document.getElementById("myNameInput");
    const targetIdInput = document.getElementById("targetIdInput");
    const onlineListEl = document.getElementById("onlineList");
    const statusBox = document.getElementById("statusBox");

    const callOverlay = document.getElementById("callOverlay");
    const callerNameEl = document.getElementById("callerName");
    const callerInitialEl = document.getElementById("callerInitial");
    const callTypeEl = document.getElementById("callType");

    const fullscreenCall = document.getElementById("fullscreenCall");
    const localVideo = document.getElementById("localVideo");
    const remoteVideo = document.getElementById("remoteVideo");
    const audioPlaceholder = document.getElementById("audioPlaceholder");
    const activePeerInitial = document.getElementById("activePeerInitial");
    const activeAudioName = document.getElementById("activeAudioName");
    const activePeerTitle = document.getElementById("activePeerTitle");
    const callTimerEl = document.getElementById("callTimer");
    const btnToggleMic = document.getElementById("btnToggleMic");
    const btnToggleCam = document.getElementById("btnToggleCam");
    const btnSwitchCam = document.getElementById("btnSwitchCam");

    const rtcConfig = {
      iceServers: [
        { urls: "stun:stun.l.google.com:19302" },
        { urls: "stun:stun1.l.google.com:19302" }
      ]
    };

    let ws = null;
    let peerConnection = null;
    let localStream = null;
    let incomingCallData = null;
    let currentPeerId = null;
    let currentPeerLabel = "";
    let currentIsVideo = true;
    let pendingCandidates = [];
    let ringTimer = null;
    let callTimerInterval = null;
    let callSeconds = 0;
    let audioCtx = null;
    let micMuted = false;
    let camOff = false;
    let facingMode = "user";
    let switchingCam = false;

    function setStatus(msg) {
      statusBox.textContent = "ສະຖານະ: " + msg;
    }

    function sendSignal(data) {
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(data));
      } else {
        setStatus("WebSocket ຍັງບໍ່ໄດ້ເຊື່ອມຕໍ່");
      }
    }

    function updateLocalMirror() {
      localVideo.style.transform = facingMode === "user" ? "scaleX(-1)" : "scaleX(1)";
    }

    function startCallTimer() {
      stopCallTimer();
      callSeconds = 0;
      callTimerEl.textContent = "00:00";
      callTimerInterval = setInterval(() => {
        callSeconds++;
        const mins = String(Math.floor(callSeconds / 60)).padStart(2, "0");
        const secs = String(callSeconds % 60).padStart(2, "0");
        callTimerEl.textContent = mins + ":" + secs;
      }, 1000);
    }

    function stopCallTimer() {
      if (callTimerInterval) {
        clearInterval(callTimerInterval);
        callTimerInterval = null;
      }
      callTimerEl.textContent = "00:00";
    }

    function openFullScreenCall(peerLabel, isVideo) {
      currentPeerLabel = peerLabel || "ຜູ້ສົນທະນາ";
      currentIsVideo = Boolean(isVideo);
      activePeerTitle.textContent = currentPeerLabel;
      activeAudioName.textContent = currentPeerLabel;
      activePeerInitial.textContent = currentPeerLabel.trim().charAt(0).toUpperCase() || "U";
      const hasRemoteVideo = remoteVideo.srcObject && remoteVideo.srcObject.getVideoTracks().length > 0;
      audioPlaceholder.classList.toggle("hidden", currentIsVideo || hasRemoteVideo);
      fullscreenCall.classList.add("active");
      startCallTimer();
    }

    function playRingToneOnce() {
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!Ctx) return;
      if (!audioCtx) audioCtx = new Ctx();
      if (audioCtx.state === "suspended") audioCtx.resume();

      const now = audioCtx.currentTime;
      [587.33, 783.99].forEach((freq, idx) => {
        const osc = audioCtx.createOscillator();
        const gain = audioCtx.createGain();
        osc.type = "sine";
        osc.frequency.setValueAtTime(freq, now + idx * 0.16);
        gain.gain.setValueAtTime(0.001, now + idx * 0.16);
        gain.gain.exponentialRampToValueAtTime(0.18, now + idx * 0.16 + 0.03);
        gain.gain.exponentialRampToValueAtTime(0.001, now + idx * 0.16 + 0.32);
        osc.connect(gain);
        gain.connect(audioCtx.destination);
        osc.start(now + idx * 0.16);
        osc.stop(now + idx * 0.16 + 0.34);
      });
    }

    function startRinging() {
      stopRinging();
      playRingToneOnce();
      ringTimer = setInterval(playRingToneOnce, 1400);
    }

    function stopRinging() {
      if (ringTimer) {
        clearInterval(ringTimer);
        ringTimer = null;
      }
    }

    function showSystemNotification(title, body) {
      if ("Notification" in window && Notification.permission === "granted") {
        const noti = new Notification(title, { body: body, requireInteraction: true });
        noti.onclick = () => { window.focus(); noti.close(); };
      }
    }

    async function setupLocalMedia(wantVideo) {
      if (localStream) return localStream;

      let stream = null;
      let actualVideo = false;
      facingMode = "user";

      if (wantVideo) {
        try {
          stream = await navigator.mediaDevices.getUserMedia({
            audio: true,
            video: { facingMode: { ideal: facingMode } }
          });
          actualVideo = true;
        } catch (camErr) {
          setStatus("ເປີດກ້ອງບໍ່ໄດ້ (" + camErr.message + ") — ລອງເປີດສະເພາະໄມໂຄຣໂຟນ...");
          stream = await navigator.mediaDevices.getUserMedia({ audio: true, video: false });
          actualVideo = false;
        }
      } else {
        stream = await navigator.mediaDevices.getUserMedia({ audio: true, video: false });
        actualVideo = false;
      }

      localStream = stream;
      localVideo.srcObject = localStream;
      updateLocalMirror();

      micMuted = false;
      camOff = !actualVideo;
      btnToggleMic.classList.remove("muted");
      btnToggleMic.textContent = "🎤";
      btnToggleCam.classList.toggle("muted", !actualVideo);
      btnToggleCam.textContent = actualVideo ? "📷" : "🚫";

      return localStream;
    }

    async function switchCamera() {
      if (switchingCam || !localStream) return;
      switchingCam = true;

      const nextFacing = facingMode === "user" ? "environment" : "user";

      try {
        const newStream = await navigator.mediaDevices.getUserMedia({
          video: { facingMode: { ideal: nextFacing } },
          audio: false
        });

        const newVideoTrack = newStream.getVideoTracks()[0];
        if (!newVideoTrack) {
          throw new Error("ບໍ່ພົບ video track ໃໝ່");
        }

        const oldVideoTrack = localStream.getVideoTracks()[0];

        if (peerConnection) {
          const sender = peerConnection
            .getSenders()
            .find((s) => s.track && s.track.kind === "video");
          if (sender) {
            await sender.replaceTrack(newVideoTrack);
          }
        }

        if (oldVideoTrack) {
          localStream.removeTrack(oldVideoTrack);
          oldVideoTrack.stop();
        }
        localStream.addTrack(newVideoTrack);
        localVideo.srcObject = localStream;

        facingMode = nextFacing;
        camOff = false;
        btnToggleCam.classList.remove("muted");
        btnToggleCam.textContent = "📷";
        updateLocalMirror();
        setStatus("ສະຫຼັບເປັນ: " + (facingMode === "user" ? "ກ້ອງໜ້າ" : "ກ້ອງຫຼັງ"));
      } catch (err) {
        setStatus("ສະຫຼັບກ້ອງບໍ່ໄດ້: " + err.message);
      } finally {
        switchingCam = false;
      }
    }

    function createPeerConnection(peerId) {
      if (peerConnection) peerConnection.close();
      currentPeerId = peerId;
      pendingCandidates = [];

      const pc = new RTCPeerConnection(rtcConfig);

      if (localStream) {
        localStream.getTracks().forEach((track) => pc.addTrack(track, localStream));
      }

      pc.ontrack = (event) => {
        const stream = event.streams && event.streams[0];
        if (stream) {
          remoteVideo.srcObject = stream;
          if (stream.getVideoTracks().length > 0) {
            audioPlaceholder.classList.add("hidden");
          }
        }
      };

      pc.onicecandidate = (event) => {
        if (event.candidate) {
          sendSignal({ type: "ice-candidate", toUserId: peerId, candidate: event.candidate });
        }
      };

      peerConnection = pc;
      return pc;
    }

    async function flushPendingCandidates() {
      if (!peerConnection || !peerConnection.remoteDescription) return;
      while (pendingCandidates.length > 0) {
        const cand = pendingCandidates.shift();
        try {
          await peerConnection.addIceCandidate(new RTCIceCandidate(cand));
        } catch (_) {}
      }
    }

    function cleanupCall(notifyPeer = false) {
      stopRinging();
      stopCallTimer();
      callOverlay.classList.remove("active");
      fullscreenCall.classList.remove("active");
      document.title = "Messenger Call (Full Screen)";

      if (notifyPeer && currentPeerId) {
        sendSignal({ type: "hangup-call", toUserId: currentPeerId });
      }
      if (peerConnection) { peerConnection.close(); peerConnection = null; }
      if (localStream) { localStream.getTracks().forEach((t) => t.stop()); localStream = null; }
      localVideo.srcObject = null;
      remoteVideo.srcObject = null;
      pendingCandidates = [];
      incomingCallData = null;
      currentPeerId = null;
      facingMode = "user";
      updateLocalMirror();
    }

    function connectWebSocket() {
      const protocol = location.protocol === "https:" ? "wss:" : "ws:";
      ws = new WebSocket(protocol + "//" + location.host + "/ws");

      ws.onopen = () => {
        setStatus("ເຊື່ອມຕໍ່ WebSocket ແລ້ວ — ກົດ ເຂົ້າລະບົບ ເພື່ອລົງທະບຽນ ID");
      };

      ws.onclose = () => {
        setStatus("WebSocket ຕັດການເຊື່ອມຕໍ່ — ກຳລັງເຊື່ອມຕໍ່ໃໝ່...");
        setTimeout(connectWebSocket, 1500);
      };

      ws.onmessage = async (event) => {
        const msg = JSON.parse(event.data);

        if (msg.type === "registered") {
          setStatus("ເຂົ້າລະບົບສຳເລັດດ້ວຍ ID: " + msg.userId);
        } else if (msg.type === "online-users") {
          onlineListEl.textContent = "ຜູ້ໃຊ້ອອນລາຍ: " + (msg.users.length ? msg.users.join(", ") : "ບໍ່ມີ");
        } else if (msg.type === "call-error") {
          cleanupCall(false);
          setStatus(msg.message);
        } else if (msg.type === "incoming-call") {
          incomingCallData = msg;
          currentPeerId = msg.fromUserId;
          callerNameEl.textContent = msg.callerName + " (" + msg.fromUserId + ")";
          callerInitialEl.textContent = (msg.callerName || "U").trim().charAt(0).toUpperCase();
          callTypeEl.textContent = msg.isVideo ? "ກຳລັງໂທວິດີໂອເຂົ້າ..." : "ກຳລັງໂທສຽງເຂົ້າ...";
          callOverlay.classList.add("active");
          document.title = "📞 ສາຍເຂົ້າຈາກ " + msg.callerName + "!";
          setStatus("ມີສາຍໂທເຂົ້າຈາກ " + msg.callerName);
          startRinging();
          showSystemNotification("ສາຍໂທເຂົ້າຈາກ " + msg.callerName, callTypeEl.textContent);
        } else if (msg.type === "call-accepted") {
          if (peerConnection) {
            await peerConnection.setRemoteDescription(new RTCSessionDescription(msg.answer));
            await flushPendingCandidates();
            openFullScreenCall("ID: " + currentPeerId, currentIsVideo);
            setStatus("ປາຍທາງຮັບສາຍແລ້ວ! ກຳລັງສົນທະນາເຕັມຈໍ");
          }
        } else if (msg.type === "call-declined") {
          cleanupCall(false);
          setStatus("ປາຍທາງປະຕິເສດສາຍ");
        } else if (msg.type === "call-ended") {
          cleanupCall(false);
          setStatus("ອີກຝັ່ງວາງສາຍແລ້ວ");
        } else if (msg.type === "ice-candidate") {
          if (msg.candidate) {
            if (peerConnection && peerConnection.remoteDescription) {
              try {
                await peerConnection.addIceCandidate(new RTCIceCandidate(msg.candidate));
              } catch (_) {}
            } else {
              pendingCandidates.push(msg.candidate);
            }
          }
        }
      };
    }

    connectWebSocket();

    document.getElementById("btnRegister").addEventListener("click", () => {
      const id = myIdInput.value.trim();
      if (!id) return;
      sendSignal({ type: "register", userId: id });
    });

    document.getElementById("btnNotiPerm").addEventListener("click", async () => {
      if (!("Notification" in window)) return;
      const perm = await Notification.requestPermission();
      setStatus("ສິດແຈ້ງເຕືອນ: " + perm);
    });

    async function startOutgoingCall(isVideo) {
      const toUserId = targetIdInput.value.trim();
      if (!toUserId) return alert("ກະລຸນາໃສ່ ID ປາຍທາງ");
      try {
        await setupLocalMedia(isVideo);
        const pc = createPeerConnection(toUserId);
        const offer = await pc.createOffer();
        await pc.setLocalDescription(offer);

        currentIsVideo = isVideo;
        sendSignal({
          type: "call-user",
          toUserId: toUserId,
          callerName: myNameInput.value.trim() || ("ID: " + myIdInput.value.trim()),
          isVideo: isVideo,
          offer: offer
        });
        setStatus("ກຳລັງໂທຫາ ID " + toUserId + "...");
      } catch (err) {
        setStatus("ເປີດໄມ/ກ້ອງບໍ່ໄດ້: " + err.message);
      }
    }

    document.getElementById("btnCallAudio").addEventListener("click", () => startOutgoingCall(false));
    document.getElementById("btnCallVideo").addEventListener("click", () => startOutgoingCall(true));

    document.getElementById("btnHangup").addEventListener("click", () => {
      cleanupCall(true);
      setStatus("ວາງສາຍແລ້ວ");
    });

    btnToggleMic.addEventListener("click", () => {
      if (!localStream) return;
      const audioTrack = localStream.getAudioTracks()[0];
      if (!audioTrack) return;
      micMuted = !micMuted;
      audioTrack.enabled = !micMuted;
      btnToggleMic.classList.toggle("muted", micMuted);
      btnToggleMic.textContent = micMuted ? "🔇" : "🎤";
    });

    btnToggleCam.addEventListener("click", () => {
      if (!localStream) return;
      const videoTrack = localStream.getVideoTracks()[0];
      if (!videoTrack) {
        setStatus("ອຸປະກອນນີ້ບໍ່ມີກ້ອງວິດີໂອ");
        return;
      }
      camOff = !camOff;
      videoTrack.enabled = !camOff;
      btnToggleCam.classList.toggle("muted", camOff);
      btnToggleCam.textContent = camOff ? "🚫" : "📷";
    });

    btnSwitchCam.addEventListener("click", switchCamera);

    document.getElementById("btnAccept").addEventListener("click", async () => {
      if (!incomingCallData) return;
      stopRinging();
      callOverlay.classList.remove("active");
      document.title = "Messenger Call (Full Screen)";

      try {
        await setupLocalMedia(incomingCallData.isVideo);
        const pc = createPeerConnection(incomingCallData.fromUserId);
        await pc.setRemoteDescription(new RTCSessionDescription(incomingCallData.offer));
        await flushPendingCandidates();
        const answer = await pc.createAnswer();
        await pc.setLocalDescription(answer);

        sendSignal({
          type: "accept-call",
          toUserId: incomingCallData.fromUserId,
          answer: answer
        });

        openFullScreenCall(incomingCallData.callerName, incomingCallData.isVideo);
        setStatus("ກຳລັງສົນທະນາເຕັມຈໍກັບ " + incomingCallData.callerName);
      } catch (err) {
        setStatus("ຮັບສາຍບໍ່ສຳເລັດ: " + err.message);
      }
    });

    document.getElementById("btnDecline").addEventListener("click", () => {
      if (incomingCallData) {
        sendSignal({ type: "decline-call", toUserId: incomingCallData.fromUserId });
      }
      cleanupCall(false);
      setStatus("ປະຕິເສດສາຍແລ້ວ");
    });
  </script>
</body>
</html>`;
