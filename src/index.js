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
    this.clients.set(server, { socket: server, userId: null, busy: false });

    server.addEventListener("message", (event) => {
      this.handleMessage(server, event.data);
    });

    const cleanup = () => {
      const info = this.clients.get(server);
      if (info && info.userId) {
        const currentEntry = this.onlineUsers.get(info.userId);
        if (currentEntry && currentEntry.socket === server) {
          this.onlineUsers.delete(info.userId);
        }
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

  sendSelfOnlineUser(ws, userId) {
    if (!userId) return;
    this.sendToSocket(ws, { type: "online-users", users: [userId] });
  }

  getTargetEntry(userId) {
    return this.onlineUsers.get(String(userId || "").trim()) || null;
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
        const requestedId = String(msg.userId || "").trim();
        if (!requestedId && !senderInfo.userId) return;

        // 1 ເຄື່ອງ 1 ID ຄົງທີ່ ບໍ່ໃຫ້ປ່ຽນ ID ຕາມລຳພັງໃຈ
        const cleanId = senderInfo.userId || requestedId;

        const oldEntry = this.onlineUsers.get(cleanId);
        if (oldEntry && oldEntry.socket && oldEntry.socket !== senderWs) {
          try { oldEntry.socket.close(1000, "Replaced by new session"); } catch (_) {}
        }

        senderInfo.userId = cleanId;
        const entry = {
          socket: senderWs,
          busy: Boolean(msg.busy ?? senderInfo.busy),
        };
        senderInfo.busy = entry.busy;
        this.onlineUsers.set(cleanId, entry);

        this.sendToSocket(senderWs, {
          type: "registered",
          userId: cleanId,
          locked: true,
        });
        this.sendSelfOnlineUser(senderWs, cleanId);
        break;
      }

      case "set-busy": {
        const isBusy = Boolean(msg.busy);
        senderInfo.busy = isBusy;
        if (senderInfo.userId) {
          const entry = this.onlineUsers.get(senderInfo.userId);
          if (entry && entry.socket === senderWs) {
            entry.busy = isBusy;
          }
        }
        break;
      }

      case "call-user": {
        if (!senderInfo.userId) {
          this.sendToSocket(senderWs, {
            type: "call-error",
            message: "ກະລຸນາກົດ ເຂົ້າລະບົບ ກ່ອນໂທ",
          });
          return;
        }

        const targetEntry = this.getTargetEntry(msg.toUserId);
        if (!targetEntry || !targetEntry.socket) {
          this.sendToSocket(senderWs, {
            type: "call-error",
            message: "ຜູ້ໃຊ້ປາຍທາງບໍ່ໄດ້ອອນລາຍ ຫຼື ບໍ່ພົບ ID",
          });
          return;
        }

        if (targetEntry.busy) {
          this.sendToSocket(senderWs, {
            type: "call-error",
            message: "ສາຍນີ້ຍັງບໍ່ຫວ່າງ",
          });
          return;
        }

        this.sendToSocket(targetEntry.socket, {
          type: "incoming-call",
          fromUserId: senderInfo.userId,
          callerName: msg.callerName || ("ID: " + senderInfo.userId),
          isVideo: Boolean(msg.isVideo),
          offer: msg.offer,
        });
        break;
      }

      case "accept-call": {
        const targetEntry = this.getTargetEntry(msg.toUserId);
        if (targetEntry && targetEntry.socket) {
          this.sendToSocket(targetEntry.socket, {
            type: "call-accepted",
            fromUserId: senderInfo.userId,
            answer: msg.answer,
          });
        }
        break;
      }

      case "decline-call": {
        const targetEntry = this.getTargetEntry(msg.toUserId);
        if (targetEntry && targetEntry.socket) {
          this.sendToSocket(targetEntry.socket, {
            type: "call-declined",
            fromUserId: senderInfo.userId,
          });
        }
        break;
      }

      case "hangup-call": {
        const targetEntry = this.getTargetEntry(msg.toUserId);
        if (targetEntry && targetEntry.socket) {
          this.sendToSocket(targetEntry.socket, {
            type: "call-ended",
            fromUserId: senderInfo.userId,
          });
        }
        break;
      }

      case "ice-candidate": {
        const targetEntry = this.getTargetEntry(msg.toUserId);
        if (targetEntry && targetEntry.socket && msg.candidate) {
          this.sendToSocket(targetEntry.socket, {
            type: "ice-candidate",
            fromUserId: senderInfo.userId,
            candidate: msg.candidate,
          });
        }
        break;
      }

      case "renegotiate-offer": {
        const targetEntry = this.getTargetEntry(msg.toUserId);
        if (targetEntry && targetEntry.socket && msg.offer) {
          this.sendToSocket(targetEntry.socket, {
            type: "renegotiate-offer",
            fromUserId: senderInfo.userId,
            offer: msg.offer,
          });
        }
        break;
      }

      case "renegotiate-answer": {
        const targetEntry = this.getTargetEntry(msg.toUserId);
        if (targetEntry && targetEntry.socket && msg.answer) {
          this.sendToSocket(targetEntry.socket, {
            type: "renegotiate-answer",
            fromUserId: senderInfo.userId,
            answer: msg.answer,
          });
        }
        break;
      }

      case "send-sticker": {
        const targetEntry = this.getTargetEntry(msg.toUserId);
        if (targetEntry && targetEntry.socket && msg.sticker) {
          this.sendToSocket(targetEntry.socket, {
            type: "receive-sticker",
            fromUserId: senderInfo.userId,
            sticker: msg.sticker,
          });
        }
        break;
      }

      case "room-chat": {
        const targetId = String(msg.toUserId || "").trim();
        const targetEntry = this.getTargetEntry(targetId);
        const text = String(msg.text || "").trim();
        const sticker = String(msg.sticker || "").trim();
        if (!text && !sticker) return;

        if (targetEntry && targetEntry.socket && targetEntry.socket.readyState === WebSocket.READY_STATE_OPEN) {
          this.sendToSocket(targetEntry.socket, {
            type: "room-chat",
            fromUserId: senderInfo.userId,
            senderName: msg.senderName || ("ID: " + senderInfo.userId),
            text,
            sticker,
            timestamp: msg.timestamp || Date.now(),
          });
        } else {
          this.sendToSocket(senderWs, {
            type: "room-chat-status",
            toUserId: targetId,
            status: "offline",
            message: "ບໍ່ສາມາດສົ່ງຫາ ID " + targetId + " (ປາຍທາງບໍ່ໄດ້ອອນລາຍ)",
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
  <title>Messenger Call</title>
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
      flex: 1; min-width: 130px; padding: 11px 14px;
      border-radius: 10px; border: 1px solid rgba(255, 255, 255, 0.14);
      background: #0f172a; color: var(--text); font-size: 0.92rem;
    }
    input[readonly] {
      opacity: 0.8;
      cursor: not-allowed;
      border-color: rgba(148, 163, 184, 0.25);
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
      z-index: 3;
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
      z-index: 3;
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

    /* Camera Picker & Remote Feeds Strip */
    .cam-picker {
      position: absolute;
      bottom: 156px;
      left: 50%;
      transform: translateX(-50%);
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
      justify-content: center;
      max-width: 94vw;
      background: rgba(15, 23, 42, 0.78);
      backdrop-filter: blur(10px);
      padding: 8px 12px;
      border-radius: 16px;
      border: 1px solid rgba(255, 255, 255, 0.12);
      z-index: 3;
    }
    .cam-chip {
      padding: 6px 11px;
      border-radius: 999px;
      font-size: 0.8rem;
      background: #334155;
      color: #f8fafc;
    }
    .cam-chip.active {
      background: var(--primary);
      color: #fff;
    }

    .remote-feeds-bar {
      position: absolute;
      top: 90px;
      left: 20px;
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
      max-width: 65vw;
      z-index: 3;
    }
    .remote-feed-btn {
      padding: 6px 10px;
      border-radius: 10px;
      font-size: 0.78rem;
      background: rgba(15, 23, 42, 0.8);
      color: #e2e8f0;
      border: 1px solid rgba(255, 255, 255, 0.18);
    }
    .remote-feed-btn.active {
      background: var(--accept);
      color: #fff;
    }

    /* Sticker Stage & Bar */
    .sticker-stage {
      position: absolute;
      inset: 0;
      pointer-events: none;
      overflow: hidden;
      z-index: 4;
    }
    .floating-sticker {
      position: absolute;
      bottom: 175px;
      left: 50%;
      transform: translateX(-50%) scale(0.6);
      font-size: 4.2rem;
      line-height: 1;
      filter: drop-shadow(0 10px 24px rgba(0, 0, 0, 0.55));
      animation: stickerPopFloat 2.2s ease-out forwards;
    }
    .sticker-bar {
      position: absolute;
      bottom: 104px;
      left: 50%;
      transform: translateX(-50%);
      display: flex;
      align-items: center;
      gap: 6px;
      background: rgba(15, 23, 42, 0.82);
      backdrop-filter: blur(10px);
      padding: 6px 12px;
      border-radius: 999px;
      border: 1px solid rgba(255, 255, 255, 0.14);
      z-index: 5;
    }
    .sticker-btn {
      width: 38px;
      height: 38px;
      padding: 0;
      border-radius: 50%;
      background: rgba(51, 65, 85, 0.7);
      font-size: 1.25rem;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    .sticker-btn:hover {
      background: rgba(0, 132, 255, 0.45);
    }

    /* Call Chat Drawer with 80 Stickers & Persistent History */
    .call-chat-drawer {
      position: fixed;
      right: 16px;
      bottom: 104px;
      width: min(370px, calc(100vw - 32px));
      height: min(470px, 64vh);
      background: rgba(15, 23, 42, 0.95);
      backdrop-filter: blur(14px);
      border: 1px solid rgba(255, 255, 255, 0.16);
      border-radius: 20px;
      box-shadow: 0 20px 45px rgba(0, 0, 0, 0.65);
      display: none;
      flex-direction: column;
      overflow: hidden;
      z-index: 10001;
    }
    .call-chat-drawer.open {
      display: flex;
    }
    .chat-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 10px 14px;
      background: rgba(30, 41, 59, 0.92);
      border-bottom: 1px solid rgba(255, 255, 255, 0.1);
      gap: 8px;
    }
    .chat-title {
      font-size: 0.9rem;
      font-weight: 700;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .chat-header-actions {
      display: flex;
      gap: 6px;
      align-items: center;
    }
    .chat-mini-btn {
      padding: 5px 8px;
      border-radius: 8px;
      font-size: 0.75rem;
      background: #334155;
      color: #f8fafc;
    }
    .chat-messages {
      flex: 1;
      overflow-y: auto;
      padding: 10px 12px;
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .chat-msg {
      max-width: 82%;
      padding: 8px 11px;
      border-radius: 14px;
      font-size: 0.86rem;
      line-height: 1.4;
      word-break: break-word;
    }
    .chat-msg.mine {
      align-self: flex-end;
      background: var(--primary);
      color: #fff;
      border-bottom-right-radius: 4px;
    }
    .chat-msg.theirs {
      align-self: flex-start;
      background: #1e293b;
      color: #f8fafc;
      border: 1px solid rgba(255, 255, 255, 0.08);
      border-bottom-left-radius: 4px;
    }
    .chat-msg.notice {
      align-self: center;
      max-width: 92%;
      background: rgba(245, 158, 11, 0.18);
      color: #fde68a;
      border: 1px solid rgba(245, 158, 11, 0.35);
      font-size: 0.78rem;
      padding: 6px 10px;
    }
    .chat-msg-sticker {
      font-size: 2.3rem;
      line-height: 1.1;
      display: block;
    }
    .chat-msg-meta {
      font-size: 0.68rem;
      opacity: 0.72;
      margin-top: 3px;
      text-align: right;
    }
    .sticker-80-panel {
      display: none;
      grid-template-columns: repeat(8, 1fr);
      gap: 4px;
      max-height: 150px;
      overflow-y: auto;
      padding: 8px 10px;
      background: rgba(2, 6, 23, 0.92);
      border-top: 1px solid rgba(255, 255, 255, 0.1);
    }
    .sticker-80-panel.open {
      display: grid;
    }
    .sticker-80-item {
      padding: 4px 0;
      border-radius: 8px;
      background: rgba(30, 41, 59, 0.75);
      font-size: 1.2rem;
      line-height: 1.2;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    .sticker-80-item:hover {
      background: rgba(0, 132, 255, 0.45);
    }
    .chat-input-row {
      display: flex;
      align-items: center;
      gap: 6px;
      padding: 8px 10px;
      background: rgba(30, 41, 59, 0.92);
      border-top: 1px solid rgba(255, 255, 255, 0.1);
    }
    .chat-input-row input {
      flex: 1;
      min-width: 0;
      padding: 8px 10px;
      font-size: 0.85rem;
      border-radius: 10px;
    }
    .chat-send-btn {
      padding: 8px 11px;
      border-radius: 10px;
      font-size: 0.82rem;
      background: var(--primary);
      color: #fff;
    }
    .chat-badge {
      position: absolute;
      top: -4px;
      right: -4px;
      min-width: 18px;
      height: 18px;
      padding: 0 4px;
      border-radius: 999px;
      background: var(--decline);
      color: #fff;
      font-size: 0.7rem;
      font-weight: 700;
      display: none;
      align-items: center;
      justify-content: center;
    }
    .chat-badge.show {
      display: flex;
    }

    .bottom-controls {
      position: absolute;
      bottom: 28px;
      left: 50%;
      transform: translateX(-50%);
      display: flex;
      align-items: center;
      gap: 10px;
      background: rgba(15, 23, 42, 0.78);
      backdrop-filter: blur(12px);
      padding: 14px 16px;
      border-radius: 999px;
      border: 1px solid rgba(255, 255, 255, 0.12);
      z-index: 5;
    }
    .ctrl-btn {
      position: relative;
      width: 50px;
      height: 50px;
      border-radius: 50%;
      display: flex;
      align-items: center;
      justify-content: center;
      font-size: 1.18rem;
      color: #fff;
      background: rgba(51, 65, 85, 0.9);
    }
    .ctrl-btn.muted {
      background: #f59e0b;
      color: #0f172a;
    }
    .ctrl-btn.multi-active {
      background: var(--accept);
      color: #fff;
    }
    .ctrl-btn.hangup {
      background: var(--decline);
      width: 56px;
      height: 56px;
    }

    .camera-hidden {
      display: none !important;
    }

    @media (max-width: 600px) {
      .pip-card {
        width: 108px;
        height: 152px;
        top: 14px;
        right: 14px;
      }
      .top-info {
        top: 14px;
        left: 14px;
      }
      .remote-feeds-bar {
        top: 82px;
        left: 14px;
      }
      .cam-picker {
        bottom: 152px;
      }
      .sticker-bar {
        bottom: 96px;
        gap: 4px;
        padding: 5px 9px;
      }
      .sticker-btn {
        width: 34px;
        height: 34px;
        font-size: 1.1rem;
      }
      .call-chat-drawer {
        right: 10px;
        bottom: 96px;
        width: calc(100vw - 20px);
        height: min(430px, 58vh);
      }
      .sticker-80-panel {
        grid-template-columns: repeat(6, 1fr);
      }
      .bottom-controls {
        bottom: 20px;
        gap: 7px;
        padding: 11px 12px;
      }
      .ctrl-btn {
        width: 44px;
        height: 44px;
        font-size: 1.05rem;
      }
      .ctrl-btn.hangup {
        width: 50px;
        height: 50px;
      }
    }

    @keyframes pulseRing {
      0% { transform: scale(0.95); opacity: 0.9; }
      100% { transform: scale(1.28); opacity: 0; }
    }

    @keyframes stickerPopFloat {
      0% {
        opacity: 0;
        transform: translateX(-50%) translateY(20px) scale(0.5);
      }
      18% {
        opacity: 1;
        transform: translateX(-50%) translateY(-10px) scale(1.12);
      }
      75% {
        opacity: 1;
        transform: translateX(-50%) translateY(-65px) scale(1);
      }
      100% {
        opacity: 0;
        transform: translateX(-50%) translateY(-105px) scale(0.9);
      }
    }
  </style>
</head>
<body>
  <div class="panel">
    <h1>Messenger Call</h1>
    <p class="sub">1 ເຄື່ອງ 1 ID ຄົງທີ່ + ແຈ້ງສາຍບໍ່ຫວ່າງ + ຫ້ອງແຊັດ 80 ສະຕິກເກີ & ບັນທຶກແຊັດ</p>

    <div class="row">
      <input id="myIdInput" placeholder="ID ຂອງເຄື່ອງ" readonly />
      <input id="myNameInput" placeholder="ຊື່ສະແດງ" />
      <button class="btn-primary" id="btnRegister" type="button">ເຂົ້າລະບົບ</button>
    </div>

    <div class="row">
      <input id="targetIdInput" placeholder="ID ປາຍທາງ (ເຊັ່ນ 1002)" />
      <button class="btn-green" id="btnCallAudio" type="button">📞 ໂທສຽງ</button>
      <button class="btn-primary" id="btnCallVideo" type="button">🎥 ໂທວິດີໂອ</button>
    </div>

    <div class="row">
      <button class="btn-gray" id="btnNotiPerm" type="button">ອະນຸຍາດ Notification</button>
    </div>

    <div class="box" id="onlineList">ຜູ້ໃຊ້ອອນລາຍ: ຍັງບໍ່ໄດ້ເຂົ້າລະບົບ</div>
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
          <button class="circle-btn btn-red" id="btnDecline" type="button">✕</button>
          <div>ປະຕິເສດ</div>
        </div>
        <div>
          <button class="circle-btn btn-green" id="btnAccept" type="button">📞</button>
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

    <div class="remote-feeds-bar" id="remoteFeedsBar"></div>

    <div class="pip-card" id="pipCard">
      <video id="localVideo" autoplay muted playsinline></video>
    </div>

    <div class="cam-picker" id="camPicker"></div>

    <div class="sticker-stage" id="stickerStage"></div>

    <div class="sticker-bar" id="stickerBar">
      <button type="button" class="sticker-btn" data-sticker="👋">👋</button>
      <button type="button" class="sticker-btn" data-sticker="❤️">❤️</button>
      <button type="button" class="sticker-btn" data-sticker="😂">😂</button>
      <button type="button" class="sticker-btn" data-sticker="👍">👍</button>
      <button type="button" class="sticker-btn" data-sticker="🔥">🔥</button>
      <button type="button" class="sticker-btn" data-sticker="🎉">🎉</button>
    </div>

    <!-- Call Chat Drawer -->
    <div class="call-chat-drawer" id="callChatDrawer">
      <div class="chat-header">
        <div class="chat-title" id="chatRoomTitle">ຫ້ອງແຊັດໃນສາຍ</div>
        <div class="chat-header-actions">
          <button type="button" class="chat-mini-btn" id="btnToggle80Stickers" title="ສະຕິກເກີ 80 ອັນ">80 ສະຕິກເກີ</button>
          <button type="button" class="chat-mini-btn" id="btnClearRoomChat" title="ລຶບແຊັດຫ້ອງນີ້">ລຶບ</button>
          <button type="button" class="chat-mini-btn" id="btnCloseRoomChat" title="ປິດແຊັດ">✕</button>
        </div>
      </div>

      <div class="chat-messages" id="chatMessages"></div>

      <div class="sticker-80-panel" id="sticker80Panel"></div>

      <div class="chat-input-row">
        <input id="chatTextInput" type="text" placeholder="ພິມຂໍ້ຄວາມ..." autocomplete="off" />
        <button type="button" class="chat-send-btn" id="btnSendRoomChat">ສົ່ງ</button>
      </div>
    </div>

    <div class="bottom-controls">
      <button class="ctrl-btn" id="btnToggleMic" type="button" title="ປິດ/ເປີດໄມ">🎤</button>
      <button class="ctrl-btn" id="btnToggleCam" type="button" title="ປິດ/ເປີດກ້ອງ">📷</button>
      <button class="ctrl-btn" id="btnSwitchCam" type="button" title="ສະຫຼັບກ້ອງຖັດໄປ">🔄</button>
      <button class="ctrl-btn" id="btnMultiCam" type="button" title="ສົ່ງທຸກກ້ອງພ້ອມກັນ">📡</button>
      <button class="ctrl-btn" id="btnOpenRoomChat" type="button" title="ຫ້ອງແຊັດ">
        💬
        <span class="chat-badge" id="chatUnreadBadge">0</span>
      </button>
      <button class="ctrl-btn hangup" id="btnHangup" type="button" title="ວາງສາຍ">📵</button>
    </div>
  </div>

  <script>
    // 0 = ເຊື່ອງຟັງຊັນກ້ອງທັງໝົດ, 1 = ເປີດໃຊ້ຟັງຊັນກ້ອງ
    const CAMERA_MODE = 1;
    const isCameraEnabled = CAMERA_MODE === 1;

    // ເຊື່ອງທັງ camera 1 ແລະ camera 0 ໃນແຖບເລືອກກ້ອງ
    const HIDDEN_CAMERA_NAMES = ["camera 1", "camera 0"];

    // 80 ສະຕິກເກີສຳລັບຫ້ອງແຊັດ
    const STICKERS_80 = [
      "😀","😃","😄","😁","😆","😅","🤣","😂",
      "🙂","🙃","😉","😊","😇","🥰","😍","🤩",
      "😘","😗","😚","😙","😋","😛","😜","🤪",
      "😝","🤑","🤗","🤭","🤫","🤔","🤐","🤨",
      "😐","😑","😶","😏","😒","🙄","😬","🤥",
      "😌","😔","😪","🤤","😴","😷","🤒","🤕",
      "🤢","🤮","🤧","🥵","🥶","🥴","😵","🤯",
      "🤠","🥳","😎","🤓","🧐","😕","😟","🙁",
      "👋","🤚","🖐️","✋","🖖","👌","🤏","✌️",
      "🤞","🤟","🤘","🤙","👍","👎","❤️","🔥"
    ];

    const STORAGE_ID_KEY = "messenger_call_locked_device_id_v1";
    const STORAGE_NAME_KEY = "messenger_call_auto_user_name_v1";
    const STORAGE_CHAT_PREFIX = "messenger_call_room_chat_v1_";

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
    const pipCardEl = document.getElementById("pipCard");
    const audioPlaceholder = document.getElementById("audioPlaceholder");
    const activePeerInitial = document.getElementById("activePeerInitial");
    const activeAudioName = document.getElementById("activeAudioName");
    const activePeerTitle = document.getElementById("activePeerTitle");
    const callTimerEl = document.getElementById("callTimer");
    const camPickerEl = document.getElementById("camPicker");
    const remoteFeedsBarEl = document.getElementById("remoteFeedsBar");
    const stickerStage = document.getElementById("stickerStage");
    const stickerBar = document.getElementById("stickerBar");

    const callChatDrawer = document.getElementById("callChatDrawer");
    const chatRoomTitle = document.getElementById("chatRoomTitle");
    const chatMessagesEl = document.getElementById("chatMessages");
    const sticker80Panel = document.getElementById("sticker80Panel");
    const chatTextInput = document.getElementById("chatTextInput");
    const chatUnreadBadge = document.getElementById("chatUnreadBadge");
    const btnOpenRoomChat = document.getElementById("btnOpenRoomChat");
    const btnCloseRoomChat = document.getElementById("btnCloseRoomChat");
    const btnToggle80Stickers = document.getElementById("btnToggle80Stickers");
    const btnClearRoomChat = document.getElementById("btnClearRoomChat");
    const btnSendRoomChat = document.getElementById("btnSendRoomChat");

    const btnToggleMic = document.getElementById("btnToggleMic");
    const btnToggleCam = document.getElementById("btnToggleCam");
    const btnSwitchCam = document.getElementById("btnSwitchCam");
    const btnMultiCam = document.getElementById("btnMultiCam");

    const rtcConfig = {
      iceServers: [
        { urls: "stun:stun.l.google.com:19302" },
        { urls: "stun:stun1.l.google.com:19302" },
        { urls: "stun:stun2.l.google.com:19302" }
      ]
    };

    let ws = null;
    let isRegistered = false;
    let registeredUserId = null;
    let isBusyInCall = false;

    let peerConnection = null;
    let localStream = null;
    let extraStreams = [];
    let remoteVideoStreams = [];
    let selectedRemoteIdx = 0;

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
    let currentDeviceId = null;
    let switchingCam = false;
    let multiCamEnabled = false;

    let chatDrawerOpen = false;
    let unreadChatCount = 0;
    let isCleaningAndroid = false;

    function stripAndroidText(text = "") {
      const reAndroid = new RegExp("\\bandroid\\b[\\s_-]*\\d*", "gi");
      const reSpaces = new RegExp("\\s{2,}", "g");
      return String(text || "")
        .replace(reAndroid, "")
        .replace(reSpaces, " ")
        .trim();
    }

    function cleanAllAndroidInPage() {
      if (isCleaningAndroid || !document.body) return;
      isCleaningAndroid = true;
      try {
        document.querySelectorAll("input, textarea").forEach((el) => {
          if (typeof el.value === "string" && /android/i.test(el.value)) {
            el.value = stripAndroidText(el.value);
          }
        });

        const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
        let node;
        while ((node = walker.nextNode())) {
          if (node.nodeValue && /android/i.test(node.nodeValue)) {
            node.nodeValue = stripAndroidText(node.nodeValue);
          }
        }
      } finally {
        isCleaningAndroid = false;
      }
    }

    function setStatus(msg) {
      statusBox.textContent = "ສະຖານະ: " + stripAndroidText(msg);
    }

    function sendSignal(data) {
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(data));
        return true;
      }
      setStatus("WebSocket ຍັງບໍ່ໄດ້ເຊື່ອມຕໍ່");
      return false;
    }

    function getActiveChatPeerId() {
      return String(
        currentPeerId ||
        (incomingCallData && incomingCallData.fromUserId) ||
        targetIdInput.value ||
        ""
      ).trim();
    }

    function setBusyState(busy) {
      isBusyInCall = Boolean(busy);
      sendSignal({ type: "set-busy", busy: isBusyInCall });
    }

    function registerCurrentId() {
      const id = registeredUserId || myIdInput.value.trim();
      if (!id) return;
      sendSignal({
        type: "register",
        userId: id,
        busy: isBusyInCall
      });
    }

    function generateDeviceNumericId() {
      const rawInfo = [
        navigator.platform || "",
        navigator.language || "",
        screen.width || 0,
        screen.height || 0,
        screen.colorDepth || 0,
        new Date().getTimezoneOffset(),
        navigator.hardwareConcurrency || 0,
        navigator.maxTouchPoints || 0
      ].join("|");

      let hash = 2166136261;
      for (let i = 0; i < rawInfo.length; i++) {
        hash ^= rawInfo.charCodeAt(i);
        hash = Math.imul(hash, 16777619);
      }

      const unsigned = hash >>> 0;
      const numId = 100000 + (unsigned % 89999999);
      return String(numId);
    }

    function detectDeviceLabel(suffix = "") {
      const ua = navigator.userAgent || "";
      if (/iphone|ipad|ipod/i.test(ua)) return ("iPhone/iPad " + suffix).trim();
      if (/windows/i.test(ua)) return ("Windows " + suffix).trim();
      if (/macintosh|mac os x/i.test(ua)) return ("Mac " + suffix).trim();
      if (/linux/i.test(ua) && !/android/i.test(ua)) return ("Linux " + suffix).trim();
      return ("User " + suffix).trim();
    }

    function initLockedDeviceId() {
      let savedId = localStorage.getItem(STORAGE_ID_KEY);
      if (!savedId) {
        savedId = generateDeviceNumericId();
        localStorage.setItem(STORAGE_ID_KEY, savedId);
      }
      myIdInput.value = savedId;
      myIdInput.readOnly = true;

      let savedName = stripAndroidText(localStorage.getItem(STORAGE_NAME_KEY) || "");
      if (!savedName) {
        savedName = detectDeviceLabel(savedId.slice(-4));
      }
      localStorage.setItem(STORAGE_NAME_KEY, savedName);
      myNameInput.value = savedName;
    }

    /* ================= Room Chat + 80 Stickers + Persistent Storage ================= */
    function getRoomStorageKey(peerId = getActiveChatPeerId()) {
      const me = registeredUserId || myIdInput.value.trim() || "me";
      const other = String(peerId || "general").trim();
      const pair = [me, other].sort().join("_");
      return STORAGE_CHAT_PREFIX + pair;
    }

    function loadRoomMessages(peerId = getActiveChatPeerId()) {
      try {
        const raw = localStorage.getItem(getRoomStorageKey(peerId));
        const list = raw ? JSON.parse(raw) : [];
        return Array.isArray(list) ? list : [];
      } catch (_) {
        return [];
      }
    }

    function saveRoomMessage(msgObj, peerId = getActiveChatPeerId()) {
      try {
        const key = getRoomStorageKey(peerId);
        const list = loadRoomMessages(peerId);
        list.push(msgObj);
        localStorage.setItem(key, JSON.stringify(list));
      } catch (_) {}
    }

    function formatTimeShort(ts) {
      const d = new Date(ts || Date.now());
      const hh = String(d.getHours()).padStart(2, "0");
      const mm = String(d.getMinutes()).padStart(2, "0");
      return hh + ":" + mm;
    }

    function appendChatBubble(msgObj, shouldScroll = true) {
      if (!chatMessagesEl || !msgObj) return;
      const item = document.createElement("div");

      if (msgObj.isNotice) {
        item.className = "chat-msg notice";
        item.textContent = stripAndroidText(msgObj.text || "");
        chatMessagesEl.appendChild(item);
        if (shouldScroll) chatMessagesEl.scrollTop = chatMessagesEl.scrollHeight;
        return;
      }

      item.className = "chat-msg " + (msgObj.isMine ? "mine" : "theirs");

      if (msgObj.sticker) {
        const stSpan = document.createElement("span");
        stSpan.className = "chat-msg-sticker";
        stSpan.textContent = msgObj.sticker;
        item.appendChild(stSpan);
      }
      if (msgObj.text) {
        const txtSpan = document.createElement("div");
        txtSpan.textContent = stripAndroidText(msgObj.text);
        item.appendChild(txtSpan);
      }

      const senderLabel = stripAndroidText(msgObj.senderName) || "ໝູ່";
      const meta = document.createElement("div");
      meta.className = "chat-msg-meta";
      meta.textContent = (msgObj.isMine ? "ຂ້ອຍ" : senderLabel) + " • " + formatTimeShort(msgObj.timestamp);
      item.appendChild(meta);

      chatMessagesEl.appendChild(item);
      if (shouldScroll) {
        chatMessagesEl.scrollTop = chatMessagesEl.scrollHeight;
      }
    }

    function renderRoomChatHistory(peerId = getActiveChatPeerId()) {
      chatMessagesEl.innerHTML = "";
      chatRoomTitle.textContent = "ຫ້ອງແຊັດ • " + (peerId ? ("ID " + peerId) : "ໃສ່ ID ປາຍທາງ");
      const history = loadRoomMessages(peerId);
      history.forEach((m) => appendChatBubble(m, false));
      chatMessagesEl.scrollTop = chatMessagesEl.scrollHeight;
    }

    function updateUnreadBadge() {
      if (unreadChatCount > 0 && !chatDrawerOpen) {
        chatUnreadBadge.textContent = unreadChatCount > 99 ? "99+" : String(unreadChatCount);
        chatUnreadBadge.classList.add("show");
      } else {
        chatUnreadBadge.textContent = "0";
        chatUnreadBadge.classList.remove("show");
      }
    }

    function setChatDrawerOpen(open) {
      chatDrawerOpen = Boolean(open);
      callChatDrawer.classList.toggle("open", chatDrawerOpen);
      if (chatDrawerOpen) {
        unreadChatCount = 0;
        updateUnreadBadge();
        renderRoomChatHistory(getActiveChatPeerId());
      }
    }

    function init80StickerPicker() {
      sticker80Panel.innerHTML = "";
      STICKERS_80.slice(0, 80).forEach((emoji) => {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "sticker-80-item";
        btn.textContent = emoji;
        btn.title = emoji;
        btn.addEventListener("click", () => {
          sendRoomMessage({ text: "", sticker: emoji });
        });
        sticker80Panel.appendChild(btn);
      });
    }

    function sendRoomMessage({ text = "", sticker = "" }) {
      const cleanText = stripAndroidText(String(text || "").trim());
      const cleanSticker = String(sticker || "").trim();
      if (!cleanText && !cleanSticker) return;

      const peerId = getActiveChatPeerId();
      if (!peerId) {
        appendChatBubble({ isNotice: true, text: "ກະລຸນາໃສ່ ID ປາຍທາງກ່ອນສົ່ງແຊັດ" }, true);
        return;
      }

      if (!isRegistered) {
        registerCurrentId();
      }

      const ts = Date.now();
      const myName = stripAndroidText(myNameInput.value.trim()) || ("ID: " + (registeredUserId || myIdInput.value.trim()));
      const msgObj = {
        isMine: true,
        senderName: myName,
        text: cleanText,
        sticker: cleanSticker,
        timestamp: ts
      };

      saveRoomMessage(msgObj, peerId);
      appendChatBubble(msgObj, true);

      if (cleanSticker) {
        spawnSticker(cleanSticker, "ຂ້ອຍ");
      }

      const sent = sendSignal({
        type: "room-chat",
        toUserId: peerId,
        senderName: myName,
        text: cleanText,
        sticker: cleanSticker,
        timestamp: ts
      });

      if (!sent) {
        appendChatBubble({ isNotice: true, text: "WebSocket ຍັງບໍ່ໄດ້ເຊື່ອມຕໍ່ — ກຳລັງເຊື່ອມຕໍ່ໃໝ່" }, true);
      }
    }

    function applyCameraVisibility() {
      const camControls = [
        btnToggleCam,
        btnSwitchCam,
        btnMultiCam,
        remoteFeedsBarEl,
        pipCardEl
      ];

      camControls.forEach((el) => {
        if (!el) return;
        el.classList.toggle("camera-hidden", !isCameraEnabled);
      });

      if (!isCameraEnabled) {
        camPickerEl.classList.add("camera-hidden");
        remoteVideo.classList.add("camera-hidden");
        audioPlaceholder.classList.remove("hidden");
      } else {
        remoteVideo.classList.remove("camera-hidden");
        camPickerEl.classList.toggle("camera-hidden", camPickerEl.children.length === 0);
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
      setBusyState(true);
      currentPeerLabel = stripAndroidText(peerLabel) || "ຜູ້ສົນທະນາ";
      currentIsVideo = Boolean(isVideo) && isCameraEnabled;
      activePeerTitle.textContent = currentPeerLabel;
      activeAudioName.textContent = currentPeerLabel;
      activePeerInitial.textContent = currentPeerLabel.trim().charAt(0).toUpperCase() || "U";
      const hasRemoteVideo = isCameraEnabled && remoteVideoStreams.length > 0;
      audioPlaceholder.classList.toggle("hidden", currentIsVideo || hasRemoteVideo);
      fullscreenCall.classList.add("active");
      startCallTimer();
      renderRoomChatHistory(getActiveChatPeerId());
      if (isCameraEnabled) {
        renderCameraPicker();
        renderRemoteFeedsBar();
      }
      applyCameraVisibility();
    }

    function spawnSticker(emoji, fromLabel = "") {
      if (!stickerStage || !emoji) return;
      const el = document.createElement("div");
      el.className = "floating-sticker";
      const randomOffset = Math.floor(Math.random() * 120) - 60;
      el.style.marginLeft = randomOffset + "px";
      el.textContent = emoji;
      if (fromLabel) {
        el.title = stripAndroidText(fromLabel);
      }
      stickerStage.appendChild(el);

      setTimeout(() => {
        el.remove();
      }, 2250);
    }

    function sendSticker(emoji) {
      if (!emoji) return;
      spawnSticker(emoji, "ຂ້ອຍ");
      const peerId = getActiveChatPeerId();
      if (peerId) {
        sendSignal({
          type: "send-sticker",
          toUserId: peerId,
          sticker: emoji
        });
      }
    }

    stickerBar.querySelectorAll(".sticker-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        sendSticker(btn.getAttribute("data-sticker"));
      });
    });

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
        const noti = new Notification(stripAndroidText(title), {
          body: stripAndroidText(body),
          requireInteraction: true
        });
        noti.onclick = () => { window.focus(); noti.close(); };
      }
    }

    async function getVideoDevices() {
      const devices = await navigator.mediaDevices.enumerateDevices();
      return devices.filter((d) => d.kind === "videoinput");
    }

    async function renderCameraPicker() {
      camPickerEl.innerHTML = "";
      if (!isCameraEnabled) {
        camPickerEl.classList.add("camera-hidden");
        return;
      }
      try {
        const devices = await getVideoDevices();
        devices.forEach((dev, idx) => {
          const fullLabel = dev.label || ("ກ້ອງ " + (idx + 1));
          const shouldHide = HIDDEN_CAMERA_NAMES.some((hiddenName) =>
            fullLabel.toLowerCase().includes(hiddenName.toLowerCase())
          );
          if (shouldHide) return;

          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "cam-chip" + (dev.deviceId === currentDeviceId ? " active" : "");
          const label = fullLabel.slice(0, 18);
          btn.textContent = label;
          btn.addEventListener("click", () => selectSpecificCamera(dev.deviceId, label));
          camPickerEl.appendChild(btn);
        });
      } catch (_) {}

      camPickerEl.classList.toggle("camera-hidden", camPickerEl.children.length === 0);
    }

    function renderRemoteFeedsBar() {
      remoteFeedsBarEl.innerHTML = "";
      if (!isCameraEnabled || remoteVideoStreams.length <= 1) return;

      remoteVideoStreams.forEach((st, idx) => {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "remote-feed-btn" + (idx === selectedRemoteIdx ? " active" : "");
        btn.textContent = "ກ້ອງໝູ່ #" + (idx + 1);
        btn.addEventListener("click", () => {
          selectedRemoteIdx = idx;
          remoteVideo.srcObject = st;
          remoteVideo.play().catch(() => {});
          renderRemoteFeedsBar();
        });
        remoteFeedsBarEl.appendChild(btn);
      });
    }

    async function setupLocalMedia(wantVideo) {
      if (localStream) return localStream;

      const useVideo = Boolean(wantVideo) && isCameraEnabled;
      let stream = null;
      let actualVideo = false;
      facingMode = "user";

      if (useVideo) {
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

      const firstVideoTrack = localStream.getVideoTracks()[0];
      currentDeviceId = firstVideoTrack && firstVideoTrack.getSettings
        ? (firstVideoTrack.getSettings().deviceId || null)
        : null;

      updateLocalMirror();
      micMuted = false;
      camOff = !actualVideo;
      btnToggleMic.classList.remove("muted");
      btnToggleMic.textContent = "🎤";
      btnToggleCam.classList.toggle("muted", !actualVideo);
      btnToggleCam.textContent = actualVideo ? "📷" : "🚫";

      if (isCameraEnabled) {
        await renderCameraPicker();
      }
      applyCameraVisibility();
      return localStream;
    }

    async function selectSpecificCamera(targetDeviceId, camLabel = "") {
      if (!isCameraEnabled || switchingCam || !localStream) return;
      switchingCam = true;

      try {
        const oldVideoTrack = localStream.getVideoTracks()[0];
        if (oldVideoTrack) {
          oldVideoTrack.stop();
          localStream.removeTrack(oldVideoTrack);
        }

        const newStream = await navigator.mediaDevices.getUserMedia({
          video: { deviceId: { exact: targetDeviceId } },
          audio: false
        });

        const newVideoTrack = newStream.getVideoTracks()[0];
        if (!newVideoTrack) throw new Error("ບໍ່ພົບ video track ໃໝ່");

        const settings = newVideoTrack.getSettings ? newVideoTrack.getSettings() : {};
        currentDeviceId = settings.deviceId || targetDeviceId;
        facingMode = settings.facingMode === "environment" ? "environment" : "user";

        if (peerConnection) {
          const sender = peerConnection
            .getSenders()
            .find((s) => s.track && s.track.kind === "video");
          if (sender) {
            await sender.replaceTrack(newVideoTrack);
          }
        }

        localStream.addTrack(newVideoTrack);
        localVideo.srcObject = null;
        localVideo.srcObject = localStream;
        await localVideo.play().catch(() => {});

        camOff = false;
        btnToggleCam.classList.remove("muted");
        btnToggleCam.textContent = "📷";
        updateLocalMirror();
        await renderCameraPicker();
        setStatus("ເລືອກກ້ອງ: " + (camLabel || currentDeviceId));
      } catch (err) {
        setStatus("ປ່ຽນກ້ອງບໍ່ໄດ້: " + err.message);
      } finally {
        switchingCam = false;
      }
    }

    async function switchCamera() {
      if (!isCameraEnabled || switchingCam || !localStream) return;
      try {
        const videoDevices = await getVideoDevices();
        if (videoDevices.length > 1) {
          const idx = videoDevices.findIndex((d) => d.deviceId === currentDeviceId);
          const nextDev = videoDevices[(idx + 1) % videoDevices.length];
          await selectSpecificCamera(nextDev.deviceId, nextDev.label || "ກ້ອງຖັດໄປ");
          return;
        }
      } catch (_) {}

      switchingCam = true;
      try {
        const nextFacing = facingMode === "user" ? "environment" : "user";
        const oldVideoTrack = localStream.getVideoTracks()[0];
        if (oldVideoTrack) {
          oldVideoTrack.stop();
          localStream.removeTrack(oldVideoTrack);
        }
        const newStream = await navigator.mediaDevices.getUserMedia({
          video: { facingMode: nextFacing },
          audio: false
        });
        const newVideoTrack = newStream.getVideoTracks()[0];
        if (!newVideoTrack) throw new Error("ບໍ່ພົບ video track");

        if (peerConnection) {
          const sender = peerConnection
            .getSenders()
            .find((s) => s.track && s.track.kind === "video");
          if (sender) await sender.replaceTrack(newVideoTrack);
        }

        localStream.addTrack(newVideoTrack);
        localVideo.srcObject = null;
        localVideo.srcObject = localStream;
        await localVideo.play().catch(() => {});
        facingMode = nextFacing;
        updateLocalMirror();
        setStatus("ສະຫຼັບເປັນ: " + (facingMode === "user" ? "ກ້ອງໜ້າ" : "ກ້ອງຫຼັງ"));
      } catch (err) {
        setStatus("ສະຫຼັບກ້ອງບໍ່ໄດ້: " + err.message);
      } finally {
        switchingCam = false;
      }
    }

    async function toggleSendAllCameras() {
      if (!isCameraEnabled || !peerConnection || !currentPeerId) {
        setStatus("ຕ້ອງຢູ່ໃນສາຍກ່ອນຈຶ່ງສົ່ງຫຼາຍກ້ອງພ້ອມກັນໄດ້");
        return;
      }

      if (!multiCamEnabled) {
        try {
          const devices = await getVideoDevices();
          const otherCams = devices.filter((d) => d.deviceId !== currentDeviceId);
          if (!otherCams.length) {
            setStatus("ອຸປະກອນນີ້ມີກ້ອງພຽງຕົວດຽວ (ບໍ່ມີກ້ອງທີ 2 ເພີ່ມ)");
            return;
          }

          let addedCount = 0;
          for (const cam of otherCams) {
            const st = await navigator.mediaDevices.getUserMedia({
              video: { deviceId: { exact: cam.deviceId } },
              audio: false
            });
            const track = st.getVideoTracks()[0];
            if (track) {
              extraStreams.push(st);
              peerConnection.addTrack(track, st);
              addedCount++;
            }
          }

          if (addedCount > 0) {
            const offer = await peerConnection.createOffer();
            await peerConnection.setLocalDescription(offer);
            sendSignal({
              type: "renegotiate-offer",
              toUserId: currentPeerId,
              offer: offer
            });
            multiCamEnabled = true;
            btnMultiCam.classList.add("multi-active");
            setStatus("ກຳລັງສົ່ງທັງໝົດ " + (1 + addedCount) + " ກ້ອງພ້ອມກັນໄປຫາອີກຝັ່ງ");
          }
        } catch (err) {
          setStatus("ເປີດກ້ອງເພີ່ມບໍ່ໄດ້: " + err.message);
        }
      } else {
        stopExtraStreams();
        multiCamEnabled = false;
        btnMultiCam.classList.remove("multi-active");
        setStatus("ປິດການສົ່ງກ້ອງເພີ່ມແລ້ວ");
      }
    }

    function stopExtraStreams() {
      extraStreams.forEach((st) => {
        st.getTracks().forEach((t) => t.stop());
      });
      extraStreams = [];
    }

    function registerRemoteStream(stream) {
      if (!stream || !isCameraEnabled) return;
      const hasVideo = stream.getVideoTracks().length > 0;
      if (!hasVideo) return;

      if (!remoteVideoStreams.includes(stream)) {
        remoteVideoStreams.push(stream);
      }
      selectedRemoteIdx = remoteVideoStreams.length - 1;
      remoteVideo.srcObject = remoteVideoStreams[selectedRemoteIdx];
      remoteVideo.play().catch(() => {});
      audioPlaceholder.classList.add("hidden");
      renderRemoteFeedsBar();
    }

    function createPeerConnection(peerId) {
      if (peerConnection) peerConnection.close();
      currentPeerId = peerId;
      pendingCandidates = [];
      remoteVideoStreams = [];
      selectedRemoteIdx = 0;
      renderRemoteFeedsBar();

      const pc = new RTCPeerConnection(rtcConfig);

      if (localStream) {
        localStream.getTracks().forEach((track) => pc.addTrack(track, localStream));
      }

      pc.ontrack = (event) => {
        if (event.streams && event.streams[0]) {
          registerRemoteStream(event.streams[0]);
        } else if (event.track) {
          const singleStream = new MediaStream([event.track]);
          registerRemoteStream(singleStream);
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
      stopExtraStreams();
      multiCamEnabled = false;
      btnMultiCam.classList.remove("multi-active");
      setChatDrawerOpen(false);
      unreadChatCount = 0;
      updateUnreadBadge();

      if (stickerStage) stickerStage.innerHTML = "";
      callOverlay.classList.remove("active");
      fullscreenCall.classList.remove("active");
      document.title = "Messenger Call";

      if (notifyPeer && currentPeerId) {
        sendSignal({ type: "hangup-call", toUserId: currentPeerId });
      }
      if (peerConnection) { peerConnection.close(); peerConnection = null; }
      if (localStream) { localStream.getTracks().forEach((t) => t.stop()); localStream = null; }
      localVideo.srcObject = null;
      remoteVideo.srcObject = null;
      remoteVideoStreams = [];
      selectedRemoteIdx = 0;
      renderRemoteFeedsBar();

      pendingCandidates = [];
      incomingCallData = null;
      currentPeerId = null;
      currentDeviceId = null;
      facingMode = "user";
      updateLocalMirror();
      setBusyState(false);
    }

    function connectWebSocket() {
      const protocol = location.protocol === "https:" ? "wss:" : "ws:";
      ws = new WebSocket(protocol + "//" + location.host + "/ws");

      ws.onopen = () => {
        setStatus("ເຊື່ອມຕໍ່ WebSocket ແລ້ວ — ກຳລັງລົງທະບຽນ ID ອັດຕະໂນມັດ...");
        registerCurrentId();
      };

      ws.onclose = () => {
        isRegistered = false;
        setStatus("WebSocket ຕັດການເຊື່ອມຕໍ່ — ກຳລັງເຊື່ອມຕໍ່ໃໝ່...");
        setTimeout(connectWebSocket, 1500);
      };

      ws.onmessage = async (event) => {
        const msg = JSON.parse(event.data);

        if (msg.type === "registered") {
          isRegistered = true;
          registeredUserId = msg.userId;
          myIdInput.value = msg.userId;
          localStorage.setItem(STORAGE_ID_KEY, msg.userId);
          onlineListEl.textContent = "ຜູ້ໃຊ້ອອນລາຍ: " + msg.userId;
          setStatus("ເຂົ້າລະບົບສຳເລັດດ້ວຍ ID: " + msg.userId + " (ລັອກ ID ຄົງທີ່)");
        } else if (msg.type === "online-users") {
          if (!isRegistered || !registeredUserId) {
            onlineListEl.textContent = "ຜູ້ໃຊ້ອອນລາຍ: ຍັງບໍ່ໄດ້ເຂົ້າລະບົບ";
          } else {
            onlineListEl.textContent = "ຜູ້ໃຊ້ອອນລາຍ: " + registeredUserId;
          }
        } else if (msg.type === "call-error") {
          cleanupCall(false);
          setStatus(msg.message);
        } else if (msg.type === "incoming-call") {
          if (isBusyInCall) {
            sendSignal({ type: "decline-call", toUserId: msg.fromUserId });
            return;
          }
          setBusyState(true);
          incomingCallData = msg;
          currentPeerId = msg.fromUserId;
          targetIdInput.value = msg.fromUserId;
          const cleanCaller = stripAndroidText(msg.callerName) || ("ID: " + msg.fromUserId);
          callerNameEl.textContent = cleanCaller + " (" + msg.fromUserId + ")";
          callerInitialEl.textContent = cleanCaller.trim().charAt(0).toUpperCase() || "U";
          callTypeEl.textContent = (msg.isVideo && isCameraEnabled)
            ? "ກຳລັງໂທວິດີໂອເຂົ້າ..."
            : "ກຳລັງໂທສຽງເຂົ້າ...";
          callOverlay.classList.add("active");
          document.title = "📞 ສາຍເຂົ້າຈາກ " + cleanCaller + "!";
          setStatus("ມີສາຍໂທເຂົ້າຈາກ " + cleanCaller);
          startRinging();
          showSystemNotification("ສາຍໂທເຂົ້າຈາກ " + cleanCaller, callTypeEl.textContent);
        } else if (msg.type === "call-accepted") {
          if (peerConnection) {
            await peerConnection.setRemoteDescription(new RTCSessionDescription(msg.answer));
            await flushPendingCandidates();
            openFullScreenCall("ID: " + currentPeerId, currentIsVideo);
            setStatus("ປາຍທາງຮັບສາຍແລ້ວ! ກຳລັງສົນທະນາ");
          }
        } else if (msg.type === "renegotiate-offer") {
          if (peerConnection && msg.offer) {
            await peerConnection.setRemoteDescription(new RTCSessionDescription(msg.offer));
            const answer = await peerConnection.createAnswer();
            await peerConnection.setLocalDescription(answer);
            sendSignal({
              type: "renegotiate-answer",
              toUserId: msg.fromUserId,
              answer: answer
            });
          }
        } else if (msg.type === "renegotiate-answer") {
          if (peerConnection && msg.answer) {
            await peerConnection.setRemoteDescription(new RTCSessionDescription(msg.answer));
          }
        } else if (msg.type === "receive-sticker") {
          spawnSticker(msg.sticker, "ID: " + msg.fromUserId);
        } else if (msg.type === "room-chat") {
          const fromId = String(msg.fromUserId || "").trim();
          if (!currentPeerId && fromId) {
            currentPeerId = fromId;
          }
          const incomingObj = {
            isMine: false,
            senderName: stripAndroidText(msg.senderName) || ("ID: " + fromId),
            text: stripAndroidText(msg.text || ""),
            sticker: msg.sticker || "",
            timestamp: msg.timestamp || Date.now()
          };
          saveRoomMessage(incomingObj, fromId);
          if (msg.sticker) {
            spawnSticker(msg.sticker, incomingObj.senderName);
          }
          if (chatDrawerOpen && getActiveChatPeerId() === fromId) {
            appendChatBubble(incomingObj, true);
          } else {
            unreadChatCount++;
            updateUnreadBadge();
          }
        } else if (msg.type === "room-chat-status") {
          if (chatDrawerOpen) {
            appendChatBubble({ isNotice: true, text: msg.message || "ສົ່ງແຊັດບໍ່ສຳເລັດ" }, true);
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

    initLockedDeviceId();
    init80StickerPicker();
    applyCameraVisibility();
    cleanAllAndroidInPage();
    connectWebSocket();

    if (document.body) {
      const androidObserver = new MutationObserver(() => {
        cleanAllAndroidInPage();
      });
      androidObserver.observe(document.body, {
        childList: true,
        subtree: true
      });
    }

    btnOpenRoomChat.addEventListener("click", () => {
      setChatDrawerOpen(!chatDrawerOpen);
    });

    btnCloseRoomChat.addEventListener("click", () => {
      setChatDrawerOpen(false);
    });

    btnToggle80Stickers.addEventListener("click", () => {
      sticker80Panel.classList.toggle("open");
    });

    btnClearRoomChat.addEventListener("click", () => {
      localStorage.removeItem(getRoomStorageKey(getActiveChatPeerId()));
      renderRoomChatHistory(getActiveChatPeerId());
    });

    btnSendRoomChat.addEventListener("click", () => {
      const val = chatTextInput.value;
      if (!val.trim()) return;
      sendRoomMessage({ text: val, sticker: "" });
      chatTextInput.value = "";
      chatTextInput.focus();
    });

    chatTextInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        e.preventDefault();
        btnSendRoomChat.click();
      }
    });

    myNameInput.addEventListener("change", () => {
      const val = stripAndroidText(myNameInput.value.trim());
      myNameInput.value = val;
      if (val) localStorage.setItem(STORAGE_NAME_KEY, val);
    });

    document.getElementById("btnRegister").addEventListener("click", () => {
      registerCurrentId();
    });

    document.getElementById("btnNotiPerm").addEventListener("click", async () => {
      if (!("Notification" in window)) return;
      const perm = await Notification.requestPermission();
      setStatus("ສິດແຈ້ງເຕືອນ: " + perm);
    });

    async function startOutgoingCall(isVideo) {
      const toUserId = targetIdInput.value.trim();
      if (!toUserId) return alert("ກະລຸນາໃສ່ ID ປາຍທາງ");
      if (isBusyInCall) {
        setStatus("ທ່ານກຳລັງລົມສາຍຢູ່");
        return;
      }
      if (!isRegistered) {
        registerCurrentId();
      }
      try {
        currentPeerId = toUserId;
        const useVideo = Boolean(isVideo) && isCameraEnabled;
        await setupLocalMedia(useVideo);
        const pc = createPeerConnection(toUserId);
        const offer = await pc.createOffer();
        await pc.setLocalDescription(offer);

        currentIsVideo = useVideo;
        const cleanCallerName = stripAndroidText(myNameInput.value.trim()) || ("ID: " + myIdInput.value.trim());
        sendSignal({
          type: "call-user",
          toUserId: toUserId,
          callerName: cleanCallerName,
          isVideo: useVideo,
          offer: offer
        });
        setStatus("ກຳລັງໂທຫາ ID " + toUserId + "...");
      } catch (err) {
        cleanupCall(false);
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
      if (!isCameraEnabled || !localStream) return;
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
    btnMultiCam.addEventListener("click", toggleSendAllCameras);

    document.getElementById("btnAccept").addEventListener("click", async () => {
      if (!incomingCallData) return;
      stopRinging();
      callOverlay.classList.remove("active");
      document.title = "Messenger Call";

      try {
        currentPeerId = incomingCallData.fromUserId;
        targetIdInput.value = incomingCallData.fromUserId;
        const useVideo = Boolean(incomingCallData.isVideo) && isCameraEnabled;
        await setupLocalMedia(useVideo);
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

        const cleanCaller = stripAndroidText(incomingCallData.callerName) || ("ID: " + currentPeerId);
        openFullScreenCall(cleanCaller, useVideo);
        setStatus("ກຳລັງສົນທະນາກັບ " + cleanCaller);
      } catch (err) {
        cleanupCall(false);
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
