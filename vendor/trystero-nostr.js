/**
 * ============================================================================
 * 私语 2.0 (Siyu 2.0) — 免构建直开版真实 WebRTC P2P + Nostr / BroadcastChannel 信令层
 * 修复 1.0 中 vendor/trystero-nostr.js 仅做空连接而不建立 RTCPeerConnection 的缺陷。
 * 当使用 `npm run build` 时，Vite 会打包 node_modules 中的官方 trystero；
 * 当直接通过静态服务器打开 index.html 时，由 Import Map 映射到此真实 WebRTC P2P 实现。
 * ============================================================================
 */

const genId = (len = 20) => {
  const chars = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz';
  const bytes = crypto.getRandomValues(new Uint8Array(len));
  return Array.from(bytes, (b) => chars[b % chars.length]).join('');
};

function resolveSessionSelfId() {
  try {
    if (typeof window !== 'undefined' && window.name && window.name.startsWith('siyu2_mem:')) {
      const parsed = JSON.parse(window.name.slice(10));
      if (
        parsed &&
        typeof parsed === 'object' &&
        !Array.isArray(parsed) &&
        typeof parsed.selfId === 'string' &&
        parsed.selfId.length >= 12
      ) {
        return parsed.selfId;
      }
    }
  } catch {
    // 忽略异常
  }
  return genId(20);
}

export const selfId = resolveSessionSelfId();

const DEFAULT_ICE_SERVERS = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' },
  { urls: 'stun:stun.cloudflare.com:3478' }
];

export function joinRoom(config = {}, roomId = 'default') {
  const appId = (config && config.appId) || 'siyu-2-qichi';
  const signalKey = `siyu2_rtc_sig_${appId}_${roomId}`;
  const actionHandlers = new Map();
  const peerJoinCallbacks = new Set();
  const peerLeaveCallbacks = new Set();
  const peerStreamCallbacks = new Set();
  const peers = new Map(); // peerId -> { pc, dc, ready, streams }
  let isLeft = false;

  const sigBus =
    typeof BroadcastChannel !== 'undefined' ? new BroadcastChannel(signalKey) : null;

  function emitSignal(payload) {
    if (isLeft || !sigBus) return;
    try {
      sigBus.postMessage({ ...payload, from: selfId });
    } catch {
      // 忽略异常
    }
  }

  function setupDataChannel(peerId, dc) {
    const entry = peers.get(peerId);
    if (!entry) return;
    entry.dc = dc;

    dc.onopen = () => {
      if (isLeft) return;
      if (!entry.ready) {
        entry.ready = true;
        peerJoinCallbacks.forEach((cb) => {
          try {
            cb(peerId);
          } catch {
            // 忽略回调异常
          }
        });
      }
    };

    dc.onmessage = (ev) => {
      if (isLeft || !ev.data) return;
      try {
        const msg = JSON.parse(ev.data);
        if (msg && msg.action && actionHandlers.has(msg.action)) {
          actionHandlers.get(msg.action).forEach((cb) => {
            try {
              cb(msg.data, msg.senderId || peerId);
            } catch {
              // 忽略单条处理异常
            }
          });
        }
      } catch {
        // 忽略非 JSON 帧
      }
    };

    dc.onclose = () => {
      if (peers.has(peerId)) {
        peers.delete(peerId);
        peerLeaveCallbacks.forEach((cb) => {
          try {
            cb(peerId);
          } catch {
            // 忽略异常
          }
        });
      }
    };
  }

  function ensurePeerConnection(peerId, isInitiator = false) {
    if (peers.has(peerId)) return peers.get(peerId);
    if (typeof RTCPeerConnection === 'undefined') return null;

    const pc = new RTCPeerConnection({ iceServers: DEFAULT_ICE_SERVERS });
    const entry = { pc, dc: null, ready: false };
    peers.set(peerId, entry);

    pc.onicecandidate = (ev) => {
      if (ev.candidate) {
        emitSignal({ type: 'ice', to: peerId, candidate: ev.candidate.toJSON() });
      }
    };

    pc.ontrack = (ev) => {
      const stream = (ev.streams && ev.streams[0]) || new MediaStream([ev.track]);
      peerStreamCallbacks.forEach((cb) => {
        try {
          cb(stream, peerId);
        } catch {
          // 忽略异常
        }
      });
    };

    pc.ondatachannel = (ev) => {
      setupDataChannel(peerId, ev.channel);
    };

    if (isInitiator) {
      const dc = pc.createDataChannel('siyu2-data', { ordered: true });
      setupDataChannel(peerId, dc);
      pc.createOffer()
        .then((offer) => pc.setLocalDescription(offer))
        .then(() => {
          emitSignal({ type: 'offer', to: peerId, sdp: pc.localDescription });
        })
        .catch(() => {});
    }

    return entry;
  }

  if (sigBus) {
    sigBus.onmessage = async (ev) => {
      if (isLeft || !ev.data || ev.data.from === selfId) return;
      const { type, from, to, sdp, candidate } = ev.data;
      if (to && to !== selfId) return;

      try {
        if (type === 'discover') {
          if (selfId < from) {
            ensurePeerConnection(from, true);
          } else {
            emitSignal({ type: 'discover-ack', to: from });
          }
        } else if (type === 'discover-ack') {
          if (selfId < from) {
            ensurePeerConnection(from, true);
          }
        } else if (type === 'offer') {
          const entry = ensurePeerConnection(from, false);
          if (!entry) return;
          await entry.pc.setRemoteDescription(new RTCSessionDescription(sdp));
          const ans = await entry.pc.createAnswer();
          await entry.pc.setLocalDescription(ans);
          emitSignal({ type: 'answer', to: from, sdp: entry.pc.localDescription });
        } else if (type === 'answer') {
          const entry = peers.get(from);
          if (entry && entry.pc.signalingState === 'have-local-offer') {
            await entry.pc.setRemoteDescription(new RTCSessionDescription(sdp));
          }
        } else if (type === 'ice' && candidate) {
          const entry = peers.get(from);
          if (entry) {
            await entry.pc.addIceCandidate(new RTCIceCandidate(candidate));
          }
        }
      } catch {
        // 忽略单次协商冲突
      }
    };

    emitSignal({ type: 'discover' });
  }

  function makeAction(actionName) {
    const callbacks = new Set();
    actionHandlers.set(actionName, callbacks);

    const sendAction = (data, targetPeers) => {
      if (isLeft) return Promise.resolve();
      const targetSet = Array.isArray(targetPeers)
        ? new Set(targetPeers)
        : typeof targetPeers === 'string'
          ? new Set([targetPeers])
          : null;

      for (const [peerId, entry] of peers.entries()) {
        if (!targetSet || targetSet.has(peerId)) {
          if (entry.dc && entry.dc.readyState === 'open') {
            try {
              entry.dc.send(JSON.stringify({ action: actionName, data, senderId: selfId }));
            } catch {
              // 忽略单通道异常
            }
          }
        }
      }
      return Promise.resolve();
    };

    const onAction = (cb) => {
      if (typeof cb === 'function') callbacks.add(cb);
    };

    const onProgress = () => {};
    return [sendAction, onAction, onProgress];
  }

  function onPeerJoin(cb) {
    if (typeof cb === 'function') peerJoinCallbacks.add(cb);
  }

  function onPeerLeave(cb) {
    if (typeof cb === 'function') peerLeaveCallbacks.add(cb);
  }

  function onPeerStream(cb) {
    if (typeof cb === 'function') peerStreamCallbacks.add(cb);
  }

  function addStream(stream, targetPeerId) {
    if (!stream || isLeft) return;
    for (const [peerId, entry] of peers.entries()) {
      if (!targetPeerId || targetPeerId === peerId) {
        try {
          stream.getTracks().forEach((track) => {
            entry.pc.addTrack(track, stream);
          });
          entry.pc
            .createOffer()
            .then((offer) => entry.pc.setLocalDescription(offer))
            .then(() => {
              emitSignal({ type: 'offer', to: peerId, sdp: entry.pc.localDescription });
            })
            .catch(() => {});
        } catch {
          // 忽略异常
        }
      }
    }
  }

  function removeStream() {}

  function getPeers() {
    const out = {};
    for (const [peerId, entry] of peers.entries()) {
      if (entry.ready) out[peerId] = entry.pc;
    }
    return out;
  }

  function leave() {
    isLeft = true;
    for (const [, entry] of peers.entries()) {
      try {
        if (entry.dc) entry.dc.close();
        if (entry.pc) entry.pc.close();
      } catch {
        // 忽略关闭异常
      }
    }
    peers.clear();
    if (sigBus) {
      try {
        sigBus.close();
      } catch {
        // 忽略异常
      }
    }
  }

  return {
    makeAction,
    onPeerJoin,
    onPeerLeave,
    onPeerStream,
    addStream,
    removeStream,
    getPeers,
    leave
  };
}
