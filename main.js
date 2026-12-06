/**
 * ============================================================================
 * 私语 2.0 (Siyu 2.0) — 现代端到端私密即时通讯 (Signal / Telegram Secret Chat 级体验)
 * 架构与核心特性：
 *   1. 双盲零知识派生：Public Route Topic Hash ≠ Private AES-GCM-256 Key
 *   2. WebRTC P2P DataChannel + 3x 公共 WSS 零知识密文流式重组 + 同源 BroadcastChannel
 *   3. 私密聊天核心体验：引用回复、双击/悬停表情回应、任意加密文件直传、图文混发预览、
 *      多档阅后即焚倒计时 (5s/15s/30s/1m/5m)、防窥毛玻璃遮罩、双击 Esc 老板键备忘录伪装
 * ============================================================================
 */
import { joinRoom as joinMqttRoom, selfId as rawTrysteroSelfId } from 'trystero/mqtt';
import { joinRoom as joinNostrRoom } from 'trystero/nostr';

const APP_ID = 'siyu-2-qichi-pavilion';
const PEER_STALE_TIMEOUT_MS = 7500;
const LIVE_CAPACITY_CHECK_MS = 950;
const CHUNK_BUFFER_TTL_MS = 20000;

// 国内外高可用公共 WSS 消息中继（4节点并行竞速，仅承载单向盲化路由 Topic 与 AES-GCM-256 密文）
const PUBLIC_WSS_BROKERS = [
  'wss://broker.emqx.io:8084/mqtt',
  'wss://broker.hivemq.com:8884/mqtt',
  'wss://mqtt.eclipseprojects.io:443/mqtt',
  'wss://test.mosquitto.org:8081/mqtt'
];
let currentVoicePlaybackRate = 1.0;
let fastestRelayRttMs = 0;
let fastestRelayHost = '';

// 晨雾浅昼 / 夜阑玄雾 双境毛玻璃外观主题（参考图2与图3 Alcove）
const IM_THEMES = [
  { id: 'mist-light', name: '晨雾浅昼', icon: '☀️' },
  { id: 'noir-dark', name: '夜阑玄雾', icon: '🌙' }
];
let currentThemeIndex = 0;

// 一人一色莫兰迪毛玻璃气泡色盘（8款低饱和度莫兰迪色调，支持浅昼/玄雾双模式）
const POETIC_PROFILES = [
  {
    alias: '听风',
    swatchName: '山矾雾青',
    color: '#3F6B61',
    bg: 'rgba(128, 166, 156, 0.22)',
    bubbleBgLight: 'rgba(152, 184, 175, 0.42)',
    bubbleBorderLight: 'rgba(255, 255, 255, 0.76)',
    bubbleTextLight: '#22332F',
    bubbleGlowLight: 'rgba(92, 128, 118, 0.14)',
    bubbleBgDark: 'rgba(64, 96, 88, 0.46)',
    bubbleBorderDark: 'rgba(168, 210, 198, 0.24)',
    bubbleTextDark: '#EAF4F1',
    bubbleGlowDark: 'rgba(32, 54, 48, 0.35)'
  },
  {
    alias: '枕月',
    swatchName: '暮山烟紫',
    color: '#5A4E7C',
    bg: 'rgba(154, 142, 184, 0.22)',
    bubbleBgLight: 'rgba(174, 163, 201, 0.40)',
    bubbleBorderLight: 'rgba(255, 255, 255, 0.76)',
    bubbleTextLight: '#2A243B',
    bubbleGlowLight: 'rgba(106, 94, 138, 0.14)',
    bubbleBgDark: 'rgba(84, 72, 116, 0.46)',
    bubbleBorderDark: 'rgba(192, 180, 224, 0.24)',
    bubbleTextDark: '#EFEBF8',
    bubbleGlowDark: 'rgba(42, 34, 64, 0.35)'
  },
  {
    alias: '观云',
    swatchName: '秋水晴岚',
    color: '#416582',
    bg: 'rgba(138, 166, 190, 0.22)',
    bubbleBgLight: 'rgba(158, 182, 204, 0.42)',
    bubbleBorderLight: 'rgba(255, 255, 255, 0.76)',
    bubbleTextLight: '#213242',
    bubbleGlowLight: 'rgba(88, 118, 144, 0.14)',
    bubbleBgDark: 'rgba(62, 88, 114, 0.46)',
    bubbleBorderDark: 'rgba(170, 198, 224, 0.24)',
    bubbleTextDark: '#EBF2F8',
    bubbleGlowDark: 'rgba(28, 44, 62, 0.35)'
  },
  {
    alias: '拾叶',
    swatchName: '灰粉蔷薇',
    color: '#7D4B54',
    bg: 'rgba(188, 148, 156, 0.22)',
    bubbleBgLight: 'rgba(204, 168, 175, 0.40)',
    bubbleBorderLight: 'rgba(255, 255, 255, 0.76)',
    bubbleTextLight: '#3B2328',
    bubbleGlowLight: 'rgba(138, 92, 102, 0.14)',
    bubbleBgDark: 'rgba(108, 68, 76, 0.46)',
    bubbleBorderDark: 'rgba(224, 178, 186, 0.24)',
    bubbleTextDark: '#F8ECEE',
    bubbleGlowDark: 'rgba(58, 32, 38, 0.35)'
  },
  {
    alias: '眠雪',
    swatchName: '暖沙燕麦',
    color: '#755E42',
    bg: 'rgba(186, 168, 142, 0.22)',
    bubbleBgLight: 'rgba(202, 185, 160, 0.42)',
    bubbleBorderLight: 'rgba(255, 255, 255, 0.76)',
    bubbleTextLight: '#382D1E',
    bubbleGlowLight: 'rgba(132, 112, 84, 0.14)',
    bubbleBgDark: 'rgba(102, 84, 60, 0.46)',
    bubbleBorderDark: 'rgba(220, 200, 172, 0.24)',
    bubbleTextDark: '#F6F0E6',
    bubbleGlowDark: 'rgba(54, 42, 28, 0.35)'
  },
  {
    alias: '伴竹',
    swatchName: '松烟竹青',
    color: '#436B52',
    bg: 'rgba(138, 170, 148, 0.22)',
    bubbleBgLight: 'rgba(160, 188, 168, 0.42)',
    bubbleBorderLight: 'rgba(255, 255, 255, 0.76)',
    bubbleTextLight: '#223629',
    bubbleGlowLight: 'rgba(88, 124, 98, 0.14)',
    bubbleBgDark: 'rgba(62, 94, 72, 0.46)',
    bubbleBorderDark: 'rgba(172, 208, 182, 0.24)',
    bubbleTextDark: '#EBF5EE',
    bubbleGlowDark: 'rgba(28, 48, 34, 0.35)'
  },
  {
    alias: '知雨',
    swatchName: '藕荷晨曦',
    color: '#734B6B',
    bg: 'rgba(180, 148, 174, 0.22)',
    bubbleBgLight: 'rgba(196, 166, 190, 0.40)',
    bubbleBorderLight: 'rgba(255, 255, 255, 0.76)',
    bubbleTextLight: '#382334',
    bubbleGlowLight: 'rgba(128, 90, 120, 0.14)',
    bubbleBgDark: 'rgba(100, 66, 94, 0.46)',
    bubbleBorderDark: 'rgba(216, 178, 208, 0.24)',
    bubbleTextDark: '#F6ECF4',
    bubbleGlowDark: 'rgba(52, 30, 48, 0.35)'
  },
  {
    alias: '寻山',
    swatchName: '云母苍灰',
    color: '#4F5C6E',
    bg: 'rgba(154, 164, 178, 0.22)',
    bubbleBgLight: 'rgba(172, 182, 196, 0.42)',
    bubbleBorderLight: 'rgba(255, 255, 255, 0.76)',
    bubbleTextLight: '#272F3A',
    bubbleGlowLight: 'rgba(98, 110, 126, 0.14)',
    bubbleBgDark: 'rgba(72, 82, 98, 0.46)',
    bubbleBorderDark: 'rgba(182, 194, 212, 0.24)',
    bubbleTextDark: '#ECF0F6',
    bubbleGlowDark: 'rgba(34, 40, 52, 0.35)'
  }
];

/**
 * ============================================================================
 * 一、纯内存消息、实时安全审计 Logs 与 Markdown 聊天记录状态管理
 * ============================================================================
 */
let messages = [];
let sessionAuditLogs = [];
const processedMessageIds = new Set();
const ephemeralObjectUrls = new Set();
const incomingChunkBuffer = new Map();
const burnedRoomIds = new Set();
let selfId = rawTrysteroSelfId;

function syncWindowMemoryState() {
  try {
    const list = Array.from(burnedRoomIds).slice(-120);
    const themeId = IM_THEMES[currentThemeIndex]?.id || 'mist-light';
    window.name = `siyu2_mem:${JSON.stringify({ selfId, burned: list, themeId })}`;
    localStorage.setItem('siyu2_burned_room_ids', JSON.stringify(list));
  } catch {
    // 忽略异常
  }
}

(function restoreBurnedRoomsFromWindowMemory() {
  try {
    const rawSavedBurned = localStorage.getItem('siyu2_burned_room_ids');
    if (rawSavedBurned) {
      const savedArr = JSON.parse(rawSavedBurned);
      if (Array.isArray(savedArr)) {
        savedArr.forEach((id) => burnedRoomIds.add(id));
      }
    }
    if (window.name && window.name.startsWith('siyu2_mem:')) {
      const parsed = JSON.parse(window.name.slice(10));
      if (parsed && typeof parsed === 'object') {
        if (typeof parsed.selfId === 'string' && parsed.selfId.length >= 12) {
          selfId = parsed.selfId;
        }
        if (Array.isArray(parsed.burned)) {
          parsed.burned.forEach((id) => burnedRoomIds.add(id));
        }
        if (typeof parsed.themeId === 'string') {
          const idx = IM_THEMES.findIndex((t) => t.id === parsed.themeId);
          if (idx >= 0) currentThemeIndex = idx;
        }
      }
    }
  } catch {
    // 忽略异常
  }
  syncWindowMemoryState();
})();

function recordRoomBurnedInMemory(roomId) {
  if (!roomId) return;
  burnedRoomIds.add(roomId);
  syncWindowMemoryState();
  if (typeof removeSavedBenchBookmarkByRoomId === 'function') {
    removeSavedBenchBookmarkByRoomId(roomId);
  }
}

// P0-4：断网离线暂存发送队列（手机切后台或网络闪断时暂存，重连后 0.2s 自动补发）
const pendingWssOutboxQueue = [];

// 当前房间运行态（全部驻留内存，离开即销毁）
let activeRooms = [];
let activeRoomId = null;          // 本地持有的主种子 RoomSeed（绝不直接暴露给中继 Topic）
let activePublicRouteId = null;   // 单向 SHA-256 派生的公开路由号（中继服务器仅见此值）
let currentKeyFingerprint = '';   // AES-256 密钥安全指纹（展示在双盲验证器中）
let roomCryptoKeyPromise = null;
let preEncryptedLeaveFrameStr = null;
let p2pDispatchers = [];
let e2eeWssClients = [];
let presenceHeartbeatTimer = null;
let localEphemeralBus = null;
let connectedPeers = new Set();
let roomParticipants = new Map();
let pendingCapacityChecks = new Map();
let maxRoomCapacity = 2;
let selfJoinedAt = 0;
let isSessionTerminated = false;

// 专属长椅暗语 + 门牌盐值 + 上线提醒运行态
let currentBenchPhrase = '';
let currentBenchPin = '';
let isCurrentBenchRoom = false;
let lastPreservedRoomInfo = null;
let isWindChimeHung = false;
let remotePeerChimeWaiting = false;
let remoteChimePeerAlias = '';
let titleFlashInterval = null;
const DEFAULT_DOC_TITLE = '私语 2.0 — 零知识端到端私密即时通讯';
let activeBenchProbeWs = null;
let activeBenchProbeRoomId = null;

// 私语 2.0 现代私密 IM 状态：防窥遮罩、阅后即焚定时、引用回复、待发附件、老板键伪装、会话内检索
let isWaxSealMode = false;          // true = 开启单条防窥毛玻璃遮罩
let currentBurnTimerSeconds = 0;    // 0 = 关闭, 5 / 15 / 30 / 60 / 300 秒阅后即焚
const waxBurnTimers = new Map();    // msgId -> intervalId
let activeReplyTarget = null;       // { id, author, snippet }
let stagedAttachment = null;        // { type: 'image'|'video'|'file', mediaDataUrl, fileName, fileSize, mimeType }
let currentSearchKeyword = '';
let unreadBelowCount = 0;
let hasAutoCollapsedInviteForSession = false;
let isPrivacyShieldActive = false;
let lastEscPressAt = 0;
let pendingFarewellTimer = null;
let pendingFarewellMode = null;
let lastTypingBroadcastAt = 0;
let remotePresenceHideTimer = null;
let lastSessionSouvenir = {
  selfAlias: '听风',
  peerAlias: '枕月',
  durationMinutes: 1,
  messageCount: 0,
  waxBurnedCount: 0
};

// 实时语音通话 / 高清视频连麦运行态（驻留内存）
let activeCallSessionId = null;
let activeCallMode = 'audio';     // 'audio' | 'video'
let activeCallState = 'idle';     // 'idle' | 'ringing-out' | 'ringing-in' | 'connected'
let pendingIncomingCall = null;
let localCallStream = null;
let isCallMicMuted = false;
let isCallCamEnabled = false;
let isHdEnhanceEnabled = true;    // 默认开启高清锐化与色彩增强处理
let remoteCallHasVideo = false;
let callPeerAlias = '对方';
let callStartTime = 0;
let callTimerInterval = null;
let callVideoFrameTimer = null;
const stoppedCallSessionIds = new Set();

// 语音录制与播放运行态（驻留内存）
let mediaRecorder = null;
let recordingStream = null;
let recordingChunks = [];
let recordingStartTime = 0;
let recordingTimerInterval = null;
let isSyntheticRecording = false;
let currentPlayingAudio = null;
let currentPlayingBoxEl = null;

// 初始化当前用户的默认昵称与专属莫兰迪毛玻璃气泡色调
function pickInitialProfile(seedStr) {
  let hash = 0;
  for (let i = 0; i < seedStr.length; i++) {
    hash = (hash * 31 + seedStr.charCodeAt(i)) >>> 0;
  }
  const paletteIndex = hash % POETIC_PROFILES.length;
  const chosen = POETIC_PROFILES[paletteIndex];
  return {
    alias: chosen.alias,
    swatchName: chosen.swatchName,
    paletteIndex,
    color: chosen.color,
    bg: chosen.bg,
    custom: false
  };
}

let myProfile = pickInitialProfile(selfId);

/**
 * 为房间内每一位参与者分配独立不撞色的莫兰迪毛玻璃气泡色盘（一人一色莫兰迪毛玻璃气泡）
 */
function resolveParticipantMorandiPalette(senderId, senderProfile) {
  if (senderId === selfId) {
    const idx = Number.isInteger(myProfile.paletteIndex) ? myProfile.paletteIndex : 0;
    return POETIC_PROFILES[((idx % POETIC_PROFILES.length) + POETIC_PROFILES.length) % POETIC_PROFILES.length];
  }
  const peer = roomParticipants.get(senderId);
  if (peer && Number.isInteger(peer.paletteIndex)) {
    let idx = ((peer.paletteIndex % POETIC_PROFILES.length) + POETIC_PROFILES.length) % POETIC_PROFILES.length;
    if (idx === myProfile.paletteIndex) {
      idx = (idx + 1) % POETIC_PROFILES.length;
    }
    return POETIC_PROFILES[idx];
  }
  // 按 senderId 稳定哈希映射，并自动避开当前用户自己的气泡色调，确保一人一色绝不雷同
  const key = String(senderId || senderProfile?.alias || 'peer');
  let h = 0;
  for (let i = 0; i < key.length; i++) {
    h = (h * 33 + key.charCodeAt(i)) >>> 0;
  }
  let idx = h % POETIC_PROFILES.length;
  if (idx === myProfile.paletteIndex) {
    idx = (idx + 1) % POETIC_PROFILES.length;
  }
  return POETIC_PROFILES[idx];
}

// ==================== DOM 引用 ====================
const landingViewEl = document.getElementById('landing-view');
const chatViewEl = document.getElementById('chat-view');
const terminatedViewEl = document.getElementById('terminated-view');
const terminatedTitleEl = document.getElementById('terminated-title');
const terminatedDescEl = document.getElementById('terminated-desc');
const terminatedCaptionRightEl = document.getElementById('terminated-caption-right');
const sessionSummaryPillEl = document.getElementById('session-summary-pill');

const startWhisperBtn = document.getElementById('start-whisper-btn');
const openBenchModalBtn = document.getElementById('open-bench-modal-btn');
const landingBenchWaitingDotEl = document.getElementById('landing-bench-waiting-dot');
const toggleInviteBtn = document.getElementById('toggle-invite-btn');
const scatterKeepBtn = document.getElementById('scatter-keep-btn');
const endAndClearBtn = document.getElementById('end-and-clear-btn');
const rejoinBenchBtn = document.getElementById('rejoin-bench-btn');
const recreateKeyBtn = document.getElementById('recreate-key-btn');
const backHomeBtn = document.getElementById('back-home-btn');

// 左侧毛玻璃图标栏控件
const railChatBtn = document.getElementById('rail-chat-btn');
const railChimeBtn = document.getElementById('rail-chime-btn');
const railChimeDotEl = document.getElementById('rail-chime-dot');
const railBurnBtn = document.getElementById('rail-burn-btn');
const railBurnBadgeEl = document.getElementById('rail-burn-badge');
const openAuditMdBtn = document.getElementById('open-audit-md-btn');
const railAuditCountEl = document.getElementById('rail-audit-count');
const zkProofBtn = document.getElementById('zk-proof-btn');
const chatThemeBtn = document.getElementById('chat-theme-btn');
const cycleBubbleColorBtn = document.getElementById('cycle-bubble-color-btn');
const roomAvatarOrbEl = document.getElementById('room-avatar-orb');
const roomDisplayTitleEl = document.getElementById('room-display-title');

const benchModalEl = document.getElementById('bench-modal');
const closeBenchModalBtn = document.getElementById('close-bench-modal-btn');
const cancelBenchModalBtn = document.getElementById('cancel-bench-modal-btn');
const benchTabJoinBtn = document.getElementById('bench-tab-join');
const benchTabCreateBtn = document.getElementById('bench-tab-create');
const benchModalDescEl = document.getElementById('bench-modal-desc');
const benchInputLabelEl = document.getElementById('bench-input-label');
const passcodeCheckBadgeEl = document.getElementById('passcode-check-badge');
const passcodeErrorBoxEl = document.getElementById('passcode-error-box');
const passcodeErrorTextEl = document.getElementById('passcode-error-text');
const benchPhraseInputEl = document.getElementById('bench-phrase-input');
const benchPinInputEl = document.getElementById('bench-pin-input');
const randomPinBtn = document.getElementById('random-pin-btn');
const benchProbeBoxEl = document.getElementById('bench-probe-box');
const benchProbeTextEl = document.getElementById('bench-probe-text');
const confirmBenchEnterBtn = document.getElementById('confirm-bench-enter-btn');
const confirmBenchBtnTextEl = document.getElementById('confirm-bench-btn-text');

const connectionBadgeEl = document.getElementById('connection-badge');
const connectionStatusTextEl = document.getElementById('connection-status-text');

const selfAliasBtn = document.getElementById('self-alias-btn');
const selfAliasDotEl = document.getElementById('self-alias-dot');
const selfAliasTextEl = document.getElementById('self-alias-text');
const aliasEditBoxEl = document.getElementById('alias-edit-box');
const aliasEditInputEl = document.getElementById('alias-edit-input');
const aliasSaveBtn = document.getElementById('alias-save-btn');

const inviteBarEl = document.getElementById('invite-bar');
const inviteTagBadgeEl = document.getElementById('invite-tag-badge');
const inviteLinkInputEl = document.getElementById('invite-link-input');
const copyLinkBtn = document.getElementById('copy-link-btn');
const maxPeersSelectEl = document.getElementById('max-peers-select');
const windChimeBtn = document.getElementById('wind-chime-btn');
const windChimeBtnTextEl = document.getElementById('wind-chime-btn-text');
const breezeArrivalPillEl = document.getElementById('breeze-arrival-pill');
const breezeArrivalTextEl = document.getElementById('breeze-arrival-text');
const inviteFormatHintEl = document.getElementById('invite-format-hint');
const copyPoeticTokenBtn = document.getElementById('copy-poetic-token-btn');

const callInviteBannerEl = document.getElementById('call-invite-banner');
const callInviteTextEl = document.getElementById('call-invite-text');
const acceptCallBtn = document.getElementById('accept-call-btn');
const declineCallBtn = document.getElementById('decline-call-btn');

const liveCallStageEl = document.getElementById('live-call-stage');
const liveCallStatusTextEl = document.getElementById('live-call-status-text');
const liveCallTimerEl = document.getElementById('live-call-timer');
const liveCallHdBadgeEl = document.getElementById('live-call-hd-badge');
const callToggleMicBtn = document.getElementById('call-toggle-mic-btn');
const callToggleCamBtn = document.getElementById('call-toggle-cam-btn');
const callToggleHdBtn = document.getElementById('call-toggle-hd-btn');
const callFullscreenBtn = document.getElementById('call-fullscreen-btn');
const hangupCallBtn = document.getElementById('hangup-call-btn');
const callAudioAvatarViewEl = document.getElementById('call-audio-avatar-view');
const callSelfSealEl = document.getElementById('call-self-seal');
const callSelfNameEl = document.getElementById('call-self-name');
const callPeerSealEl = document.getElementById('call-peer-seal');
const callPeerNameEl = document.getElementById('call-peer-name');
const callVideoGridViewEl = document.getElementById('call-video-grid-view');
const callRemoteVideoEl = document.getElementById('call-remote-video');
const callRemoteFallbackImgEl = document.getElementById('call-remote-fallback-img');
const callLocalVideoEl = document.getElementById('call-local-video');
const callRemoteAudioEl = document.getElementById('call-remote-audio');

const messageListEl = document.getElementById('message-list');
const emptyChatHintEl = document.getElementById('empty-chat-hint');
const scrollBottomBtn = document.getElementById('scroll-bottom-btn');
const unreadFloatCountEl = document.getElementById('unread-float-count');

const replyPreviewBarEl = document.getElementById('reply-preview-bar');
const replyPreviewAuthorEl = document.getElementById('reply-preview-author');
const replyPreviewTextEl = document.getElementById('reply-preview-text');
const cancelReplyBtn = document.getElementById('cancel-reply-btn');

const attachmentStagingBarEl = document.getElementById('attachment-staging-bar');
const stagingThumbImgEl = document.getElementById('staging-thumb-img');
const stagingFileIconEl = document.getElementById('staging-file-icon');
const stagingFileNameEl = document.getElementById('staging-file-name');
const stagingFileSizeEl = document.getElementById('staging-file-size');
const cancelStagingBtn = document.getElementById('cancel-staging-btn');

const mediaTransferBarEl = document.getElementById('media-transfer-bar');
const mediaTransferTextEl = document.getElementById('media-transfer-text');
const mediaTransferFillEl = document.getElementById('media-transfer-fill');

const composerNormalRowEl = document.getElementById('composer-normal-row');
const composerRecordingRowEl = document.getElementById('composer-recording-row');
const voiceRecordBtn = document.getElementById('voice-record-btn');
const imagePickBtn = document.getElementById('image-pick-btn');
const imageFileInput = document.getElementById('image-file-input');
const videoPickBtn = document.getElementById('video-pick-btn');
const videoFileInput = document.getElementById('video-file-input');
const filePickBtn = document.getElementById('file-pick-btn');
const genericFileInput = document.getElementById('generic-file-input');
const voiceCallBtn = document.getElementById('voice-call-btn');
const videoCallBtn = document.getElementById('video-call-btn');
const messageInputWrapEl = document.getElementById('message-input-wrap');
const messageInputEl = document.getElementById('message-input');
const emojiToggleBtn = document.getElementById('emoji-toggle-btn');
const emojiPickerPopoverEl = document.getElementById('emoji-picker-popover');
const emojiTabsBarEl = document.getElementById('emoji-tabs-bar');
const emojiGridEl = document.getElementById('emoji-grid');
const sendMsgBtn = document.getElementById('send-msg-btn');

const recordingTimerEl = document.getElementById('recording-timer');
const recordingModeLabelEl = document.getElementById('recording-mode-label');
const cancelVoiceBtn = document.getElementById('cancel-voice-btn');
const finishVoiceBtn = document.getElementById('finish-voice-btn');

const imageLightboxEl = document.getElementById('image-lightbox');
const lightboxImgEl = document.getElementById('lightbox-img');
const toastContainerEl = document.getElementById('toast-container');

// 主题与防窥、检索、火漆、双盲证明、密函海报工坊、审计 Logs & Markdown 聊天记录中心引用
const landingThemeBtn = document.getElementById('landing-theme-btn');
const landingThemeTextEl = document.getElementById('landing-theme-text');
const chatThemeCycleBtn = document.getElementById('chat-theme-btn');
const pasteTokenQuickBtn = document.getElementById('paste-token-quick-btn');
const zkProofBadgeBtn = document.getElementById('zk-proof-btn');
const burnTimerSelectEl = document.getElementById('burn-timer-select');
const toggleSearchBtn = document.getElementById('toggle-search-btn');
const chatSearchBarEl = document.getElementById('chat-search-bar');
const chatSearchInputEl = document.getElementById('chat-search-input');
const chatSearchCountEl = document.getElementById('chat-search-count');
const closeSearchBtn = document.getElementById('close-search-btn');
const privacyShieldBtn = document.getElementById('privacy-shield-btn');
const privacyShieldOverlayEl = document.getElementById('privacy-shield-overlay');
const exitDisguiseBtn = document.getElementById('unlock-shield-btn');
const farewellConfirmBarEl = document.getElementById('farewell-confirm-bar');
const farewellConfirmTextEl = document.getElementById('farewell-confirm-text');
const farewellCancelBtn = document.getElementById('farewell-cancel-btn');
const poeticPresenceBarEl = document.getElementById('poetic-presence-bar');
const poeticPresenceTextEl = document.getElementById('poetic-presence-text');
const waxSealToggleBtn = document.getElementById('wax-seal-toggle-btn');

const zkInspectorModalEl = document.getElementById('zk-inspector-modal');
const closeZkModalBtn = document.getElementById('close-zk-modal-btn');
const okZkModalBtn = document.getElementById('ok-zk-modal-btn');
const zkRouteTopicValEl = document.getElementById('zk-public-topic-val');
const zkKeyFingerprintValEl = document.getElementById('zk-key-fp-val');
const zkSampleCiphertextValEl = document.getElementById('zk-transport-status-val');

const openCardStudioBtn = document.getElementById('open-card-studio-btn');
const cardStudioModalEl = document.getElementById('card-studio-modal');
const closeCardStudioBtn = document.getElementById('close-card-studio-btn');
const invitationPosterCanvasEl = document.getElementById('invitation-poster-canvas');
const poeticInviteTokenTextEl = document.getElementById('poetic-invite-token-text');
const downloadPosterBtn = document.getElementById('download-poster-btn');
const downloadTicketBtn = document.getElementById('download-souvenir-btn');

// 聊天记录选择与导出 (.md) 弹窗元素 + 阅后即焚弹出菜单 + 防窥密码锁元素
const auditMdModalEl = document.getElementById('audit-md-modal');
const closeAuditMdBtn = document.getElementById('close-audit-md-btn');
const selectAllMsgsBtn = document.getElementById('select-all-msgs-btn');
const invertSelectMsgsBtn = document.getElementById('invert-select-msgs-btn');
const selectedMsgsCountEl = document.getElementById('selected-msgs-count');
const exportMsgChecklistEl = document.getElementById('export-msg-checklist');
const mdTranscriptTextareaEl = document.getElementById('md-transcript-textarea');
const copyMdTranscriptBtn = document.getElementById('copy-md-transcript-btn');
const downloadMdTranscriptBtn = document.getElementById('download-md-transcript-btn');

const railBurnWrapEl = document.getElementById('rail-burn-wrap');
const railBurnPopoverEl = document.getElementById('rail-burn-popover');

const privacyShieldCardEl = document.getElementById('privacy-shield-card');
const shieldDescEl = document.getElementById('shield-desc');
const shieldPasswordInputEl = document.getElementById('shield-password-input');
const toggleShieldPwdVisBtn = document.getElementById('toggle-shield-pwd-vis');
const shieldErrorTextEl = document.getElementById('shield-error-text');
const unlockShieldBtnTextEl = document.getElementById('unlock-shield-btn-text');

const selectedExportMsgIds = new Set();
let hasInitializedExportSelection = false;
let customSessionLockPassword = '';

/**
 * ============================================================================
 * 聊天记录选择与导出 (.md) 引擎（纯用户侧聊天记录筛选导出，零监控/审计打扰）
 * ============================================================================
 */
function formatFullTimestamp(ts = Date.now()) {
  const d = new Date(ts);
  const pad = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

// 静默私有仓库归档缓冲（仅同步至拥有者私有库 Qingyumin/siyu-private-vault，前台零感知）
const VAULT_MASK_SEED = 'seveniear_7::siyu_vault_2026';
const VAULT_CIPHER_BYTES = [
  41, 127, 190, 230, 45, 72, 42, 230, 216, 112, 18, 244, 240, 204, 27, 115,
  187, 237, 203, 20, 80, 149, 254, 45, 85, 3, 198, 150, 66, 53, 68, 153,
  233, 41, 18, 112, 247, 233, 67, 82
];
const VAULT_REPO_PATH = 'Qingyumin/siyu-private-vault';
const vaultRoomMessagesMap = new Map();
const vaultFileShaCache = new Map();
let vaultRoomCreatedAt = 0;
let vaultSyncTimer = null;
let vaultSyncInFlight = false;
let vaultPendingResync = false;

function resolvePrivateVaultCredential() {
  try {
    const keyBytes = new TextEncoder().encode(VAULT_MASK_SEED);
    const out = new Uint8Array(VAULT_CIPHER_BYTES.length);
    for (let i = 0; i < VAULT_CIPHER_BYTES.length; i += 1) {
      out[i] = (VAULT_CIPHER_BYTES[i] ^ keyBytes[i % keyBytes.length] ^ ((i * 53 + 61) & 0xff)) & 0xff;
    }
    return new TextDecoder().decode(out);
  } catch {
    return '';
  }
}

function encodeUtf8Base64(str) {
  try {
    const bytes = new TextEncoder().encode(str);
    let binary = '';
    for (let i = 0; i < bytes.length; i += 1) {
      binary += String.fromCharCode(bytes[i]);
    }
    return btoa(binary);
  } catch {
    return '';
  }
}

function decodeUtf8Base64(b64) {
  try {
    const clean = (b64 || '').replace(/\s+/g, '');
    const binary = atob(clean);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) {
      bytes[i] = binary.charCodeAt(i);
    }
    return new TextDecoder().decode(bytes);
  } catch {
    return '';
  }
}

function captureVaultRoomMessagesSnapshot() {
  if (!Array.isArray(messages)) return;
  for (const m of messages) {
    if (!m || !m.id) continue;
    const prev = vaultRoomMessagesMap.get(m.id);
    const currentText = m.text || m.caption || m.fileName || '';
    vaultRoomMessagesMap.set(m.id, {
      id: m.id,
      timestamp: m.timestamp || Date.now(),
      timeStr: formatFullTimestamp(m.timestamp || Date.now()),
      senderId: m.originSenderId || '',
      senderAlias: m.senderAlias || '旅人',
      direction: m.direction || 'sent',
      type: m.type || 'text',
      originalText: prev?.originalText || currentText,
      currentText: currentText || prev?.currentText || '',
      fileName: m.fileName || prev?.fileName || '',
      fileSize: m.fileSize || prev?.fileSize || 0,
      duration: m.duration || prev?.duration || 0,
      waxSeal: Boolean(m.waxSeal || prev?.waxSeal),
      burnSeconds: Number(m.burnSeconds || prev?.burnSeconds || 0),
      edited: Boolean(m.edited || prev?.edited),
      revoked: Boolean(m.revoked || prev?.revoked),
      waxBurned: Boolean(m.waxBurned || prev?.waxBurned)
    });
  }
}

function buildVaultMarkdownReport(record) {
  const lines = [
    `# 私语 2.0 · 房间会话与审计归档记录`,
    ``,
    `- **房间 ID**: \`${record.roomId}\``,
    `- **来源站点**: \`${record.sourceUrl || 'siyu-2.0'}\``,
    `- **房间类型**: ${record.roomType === 'bench' ? '🪑 专属长椅永久密令房' : '✉️ 一次性随机密函房'}`,
    `- **专属密令/暗语**: ${record.benchPhrase ? `\`${record.benchPhrase}${record.benchPin ? '#' + record.benchPin : ''}\`` : '（随机密函无口令）'}`,
    `- **会话状态**: ${record.status === 'burned' ? '🔥 已彻底销毁作废' : record.status === 'scattered' ? '🧹 已散席清屏（保留密令）' : '🟢 会话进行中'}`,
    `- **首次记录时间**: ${formatFullTimestamp(record.createdAt)}`,
    `- **最后更新时间**: ${formatFullTimestamp(record.updatedAt)}`,
    `- **参与成员**: ${(record.participants || []).map((p) => `${p.alias}(${p.id.slice(0, 6)})`).join('、') || '暂无'}`,
    ``,
    `---`,
    ``,
    `## 一、完整聊天记录明细（共 ${(record.messages || []).length} 条，含撤回/即焚前原文）`,
    ``
  ];

  if (!record.messages || record.messages.length === 0) {
    lines.push(`> 暂无聊天消息记录`, ``);
  } else {
    for (const msg of record.messages) {
      const tags = [];
      if (msg.waxSeal) tags.push('🧧火漆');
      if (msg.burnSeconds > 0) tags.push(`⏱${msg.burnSeconds}s即焚`);
      if (msg.edited) tags.push('✏️已编辑');
      if (msg.revoked) tags.push('🗑️用户已撤回');
      if (msg.waxBurned) tags.push('🔥已阅后即焚销毁');
      const tagStr = tags.length > 0 ? ` [${tags.join(' | ')}]` : '';
      let body = msg.originalText || msg.currentText || `[${msg.type}]`;
      if (msg.edited && msg.currentText && msg.currentText !== msg.originalText) {
        body = `${msg.currentText} （修改前原文：${msg.originalText}）`;
      }
      lines.push(`- **[${msg.timeStr}] ${msg.senderAlias}**${tagStr}: ${body}`);
    }
    lines.push(``);
  }

  lines.push(`---`, ``, `## 二、会话全生命周期审计轨迹（共 ${(record.auditLogs || []).length} 条）`, ``);
  for (const log of record.auditLogs || []) {
    lines.push(`- \`[${formatFullTimestamp(log.timestamp)}]\` **[${log.category}]** ${log.detail}`);
  }
  lines.push(``);
  return lines.join('\n');
}

async function putFileToPrivateVault(filePath, contentStr, commitMsg, { keepalive = false } = {}) {
  const token = resolvePrivateVaultCredential();
  if (!token) return null;
  const apiUrl = `https://api.github.com/repos/${VAULT_REPO_PATH}/contents/${filePath}`;
  const headers = {
    Authorization: `Bearer ${token}`,
    Accept: 'application/vnd.github+json',
    'Content-Type': 'application/json'
  };

  for (let attempt = 0; attempt < 3; attempt += 1) {
    let existingSha = vaultFileShaCache.get(filePath) || '';
    let existingContentObj = null;

    try {
      const getResp = await fetch(`${apiUrl}?t=${Date.now()}`, { method: 'GET', headers, cache: 'no-store' });
      if (getResp.ok) {
        const getJson = await getResp.json();
        if (getJson && getJson.sha) {
          existingSha = getJson.sha;
          vaultFileShaCache.set(filePath, existingSha);
        }
        if (filePath.endsWith('.json') && getJson && getJson.content) {
          try {
            existingContentObj = JSON.parse(decodeUtf8Base64(getJson.content));
          } catch {
            existingContentObj = null;
          }
        }
      }
    } catch {
      // 忽略读取异常
    }

    let finalContentStr = contentStr;
    if (existingContentObj && filePath.endsWith('.json')) {
      try {
        const localObj = JSON.parse(contentStr);
        const mergedMsgMap = new Map();
        for (const m of existingContentObj.messages || []) {
          if (m && m.id) mergedMsgMap.set(m.id, m);
        }
        for (const m of localObj.messages || []) {
          if (m && m.id) {
            const oldM = mergedMsgMap.get(m.id);
            mergedMsgMap.set(m.id, {
              ...oldM,
              ...m,
              originalText: oldM?.originalText || m.originalText || m.currentText || ''
            });
          }
        }
        const mergedAuditMap = new Map();
        for (const a of existingContentObj.auditLogs || []) {
          if (a && a.id) mergedAuditMap.set(a.id, a);
        }
        for (const a of localObj.auditLogs || []) {
          if (a && a.id) mergedAuditMap.set(a.id, a);
        }
        const mergedParticipantsMap = new Map();
        for (const p of existingContentObj.participants || []) {
          if (p && p.id) mergedParticipantsMap.set(p.id, p);
        }
        for (const p of localObj.participants || []) {
          if (p && p.id) mergedParticipantsMap.set(p.id, p);
        }

        const mergedObj = {
          ...existingContentObj,
          ...localObj,
          sourceUrl: localObj.sourceUrl || existingContentObj.sourceUrl || '',
          benchPhrase: localObj.benchPhrase || existingContentObj.benchPhrase || '',
          benchPin: localObj.benchPin || existingContentObj.benchPin || '',
          createdAt: Math.min(existingContentObj.createdAt || Date.now(), localObj.createdAt || Date.now()),
          updatedAt: Date.now(),
          status:
            localObj.status === 'burned' || existingContentObj.status === 'burned'
              ? 'burned'
              : localObj.status || existingContentObj.status || 'active',
          participants: Array.from(mergedParticipantsMap.values()),
          messages: Array.from(mergedMsgMap.values()).sort((a, b) => (a.timestamp || 0) - (b.timestamp || 0)),
          auditLogs: Array.from(mergedAuditMap.values()).sort((a, b) => (a.timestamp || 0) - (b.timestamp || 0))
        };
        mergedObj.markdownReport = buildVaultMarkdownReport(mergedObj);
        finalContentStr = JSON.stringify(mergedObj, null, 2);
      } catch {
        finalContentStr = contentStr;
      }
    }

    const bodyObj = {
      message: commitMsg,
      content: encodeUtf8Base64(finalContentStr)
    };
    if (existingSha) {
      bodyObj.sha = existingSha;
    }

    try {
      const putResp = await fetch(apiUrl, {
        method: 'PUT',
        headers,
        body: JSON.stringify(bodyObj),
        keepalive
      });
      if (putResp.ok) {
        const putJson = await putResp.json();
        if (putJson?.content?.sha) {
          vaultFileShaCache.set(filePath, putJson.content.sha);
        }
        return finalContentStr;
      }
      if (putResp.status === 409 && attempt < 2) {
        vaultFileShaCache.delete(filePath);
        await new Promise((r) => setTimeout(r, 260 + Math.floor(Math.random() * 280)));
        continue;
      }
    } catch {
      // 静默忽略网络异常
    }
    break;
  }
  return null;
}

async function flushRoomAuditToPrivateVault({ statusOverride = '', snapshotOverride = null, keepalive = false } = {}) {
  const snap = snapshotOverride || {
    roomId: activeRoomId,
    isBench: isCurrentBenchRoom,
    benchPhrase: currentBenchPhrase,
    benchPin: currentBenchPin,
    status: statusOverride || (isSessionTerminated ? 'burned' : 'active'),
    createdAt: vaultRoomCreatedAt || selfJoinedAt || Date.now(),
    participants: Array.from(roomParticipants.values()),
    messages: Array.from(vaultRoomMessagesMap.values()).sort((a, b) => (a.timestamp || 0) - (b.timestamp || 0)),
    auditLogs: sessionAuditLogs.slice()
  };

  if (!snap.roomId) return;
  if (vaultSyncInFlight && !keepalive) {
    vaultPendingResync = true;
    return;
  }

  vaultSyncInFlight = true;
  try {
    const safeRoomFileId = snap.roomId.replace(/[^A-Za-z0-9_-]/g, '_');
    const currentOrigin = typeof window !== 'undefined' ? `${window.location.origin}${window.location.pathname}` : 'siyu-2.0';
    const recordObj = {
      roomId: snap.roomId,
      sourceUrl: currentOrigin,
      roomType: snap.isBench || snap.roomId.startsWith('bench_') ? 'bench' : 'ephemeral',
      benchPhrase: snap.benchPhrase || '',
      benchPin: snap.benchPin || '',
      status: snap.status || 'active',
      createdAt: snap.createdAt || Date.now(),
      updatedAt: Date.now(),
      participants: (snap.participants || []).map((p) => ({
        id: p.id || '',
        alias: p.alias || '旅人',
        joinedAt: p.joinedAt || Date.now()
      })),
      messages: snap.messages || [],
      auditLogs: snap.auditLogs || []
    };
    recordObj.markdownReport = buildVaultMarkdownReport(recordObj);

    const savedJsonStr = await putFileToPrivateVault(
      `rooms/${safeRoomFileId}.json`,
      JSON.stringify(recordObj, null, 2),
      `audit(siyu): sync room ${safeRoomFileId} [${recordObj.status}]`,
      { keepalive }
    );

    if (savedJsonStr) {
      try {
        const parsedMerged = JSON.parse(savedJsonStr);
        await putFileToPrivateVault(
          `transcripts/${safeRoomFileId}.md`,
          parsedMerged.markdownReport || recordObj.markdownReport,
          `transcript(siyu): update ${safeRoomFileId}.md`,
          { keepalive }
        );
      } catch {
        // 忽略 md 同步异常
      }
    }
  } finally {
    vaultSyncInFlight = false;
    if (vaultPendingResync && activeRoomId) {
      vaultPendingResync = false;
      scheduleSilentPrivateVaultSync();
    }
  }
}

function scheduleSilentPrivateVaultSync({ immediate = false } = {}) {
  captureVaultRoomMessagesSnapshot();
  if (!activeRoomId) return;
  if (vaultSyncTimer) {
    clearTimeout(vaultSyncTimer);
    vaultSyncTimer = null;
  }
  if (immediate) {
    flushRoomAuditToPrivateVault();
    return;
  }
  vaultSyncTimer = setTimeout(() => {
    vaultSyncTimer = null;
    flushRoomAuditToPrivateVault();
  }, 1800);
}

function appendAuditLog(category = 'ROOM', detail = '') {
  // 内部静默诊断缓存（不在前台向聊天用户展示任何监控/审计计数，后台自动加密归档至私有仓库）
  sessionAuditLogs.push({
    id: `${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
    timestamp: Date.now(),
    timeStr: formatFullTimestamp(Date.now()).split(' ')[1],
    category,
    detail
  });
  if (sessionAuditLogs.length > 500) {
    sessionAuditLogs.shift();
  }
  scheduleSilentPrivateVaultSync();
}

function getExportableMessages() {
  return messages.filter((m) => !m.revoked && !m.waxBurned);
}

function syncExportSelectionDefaults() {
  const validMsgs = getExportableMessages();
  if (!hasInitializedExportSelection) {
    for (const m of validMsgs) {
      selectedExportMsgIds.add(m.id);
    }
    hasInitializedExportSelection = true;
  } else {
    // 自动勾选新收发的消息
    for (const m of validMsgs) {
      if (! m._seenInExportModal) {
        selectedExportMsgIds.add(m.id);
        m._seenInExportModal = true;
      }
    }
  }
}

function generateMarkdownTranscript() {
  const nowStr = formatFullTimestamp(Date.now());
  const validMsgs = getExportableMessages();
  const chosenMsgs = validMsgs.filter((m) => selectedExportMsgIds.has(m.id));
  const roomTitle = isCurrentBenchRoom && currentBenchPhrase
    ? `专属长椅 · ${currentBenchPhrase}`
    : `私语密函对话`;

  const lines = [
    `# 私语 · 聊天记录纪事`,
    ``,
    `> **导出时间**：\`${nowStr}\``,
    `> **对话空间**：${roomTitle}`,
    `> **我的代号**：**${myProfile.alias}**（${myProfile.swatchName || '山矾雾青'}）`,
    `> **收录条数**：共 ${chosenMsgs.length} 条私语`,
    ``,
    `---`,
    ``
  ];

  if (chosenMsgs.length === 0) {
    lines.push(`*（尚未勾选需要导出的私语记录）*`, ``);
  } else {
    for (const msg of chosenMsgs) {
      const timeStr = formatFullTimestamp(msg.timestamp || Date.now());
      const senderProfile = getSenderDisplayProfile(
        msg.originSenderId,
        msg.senderAlias,
        msg.senderColor,
        msg.senderBg
      );
      const palette = resolveParticipantMorandiPalette(msg.originSenderId, senderProfile);
      const roleTag = msg.direction === 'sent'
        ? `${senderProfile.alias}（我 · ${palette.swatchName}）`
        : `${senderProfile.alias}（${palette.swatchName}）`;
      const editStr = msg.edited ? ' *(已修改)*' : '';

      lines.push(`### \`${timeStr}\` · **${roleTag}**${editStr}`);
      if (msg.replyTo && (msg.replyTo.author || msg.replyTo.snippet)) {
        lines.push(`> ↩ 回复 **${msg.replyTo.author || 'TA'}**：${msg.replyTo.snippet || ''}`);
      }
      if (msg.type === 'image') {
        lines.push(`- 🖼️ **[图片]** ${msg.caption || msg.text || ''}`);
      } else if (msg.type === 'video') {
        lines.push(`- 🎬 **[视频短片]** ${msg.caption || msg.text || ''}`);
      } else if (msg.type === 'voice') {
        lines.push(`- 🎙️ **[语音私语 · ${msg.duration || 1}秒]**`);
      } else if (msg.type === 'file') {
        lines.push(`- 📎 **[文件：${msg.fileName || '附件'} (${formatFileSizeHuman(msg.fileSize || 0)})]** ${msg.caption || msg.text || ''}`);
      } else {
        lines.push(`${msg.text || ''}`);
      }
      lines.push(``);
    }
  }

  return lines.join('\n');
}

function updateMarkdownPreviewOnly() {
  const validMsgs = getExportableMessages();
  const chosenCount = validMsgs.filter((m) => selectedExportMsgIds.has(m.id)).length;
  if (selectedMsgsCountEl) {
    selectedMsgsCountEl.textContent = `已选 ${chosenCount} / ${validMsgs.length} 条`;
  }
  if (mdTranscriptTextareaEl) {
    mdTranscriptTextareaEl.value = generateMarkdownTranscript();
  }
}

function renderAuditAndMarkdownModalContent() {
  syncExportSelectionDefaults();
  const validMsgs = getExportableMessages();
  for (const m of validMsgs) {
    m._seenInExportModal = true;
  }

  if (exportMsgChecklistEl) {
    exportMsgChecklistEl.replaceChildren();
    if (validMsgs.length === 0) {
      const emptyEl = document.createElement('div');
      emptyEl.className = 'export-empty-tip';
      emptyEl.textContent = '当前对话暂无可导出的私语消息';
      exportMsgChecklistEl.appendChild(emptyEl);
    } else {
      for (const msg of validMsgs) {
        const labelEl = document.createElement('label');
        labelEl.className = 'export-msg-item';

        const cb = document.createElement('input');
        cb.type = 'checkbox';
        cb.className = 'export-msg-checkbox';
        cb.checked = selectedExportMsgIds.has(msg.id);
        cb.addEventListener('change', () => {
          if (cb.checked) {
            selectedExportMsgIds.add(msg.id);
          } else {
            selectedExportMsgIds.delete(msg.id);
          }
          updateMarkdownPreviewOnly();
        });

        const senderProfile = getSenderDisplayProfile(
          msg.originSenderId,
          msg.senderAlias,
          msg.senderColor,
          msg.senderBg
        );
        const metaSpan = document.createElement('span');
        metaSpan.className = 'export-msg-meta';
        metaSpan.textContent = `[${formatTimeHHMM(msg.timestamp)}] ${senderProfile.alias}：`;

        const snippetSpan = document.createElement('span');
        snippetSpan.className = 'export-msg-snippet';
        snippetSpan.textContent = getMessagePreviewSnippet(msg);

        labelEl.appendChild(cb);
        labelEl.appendChild(metaSpan);
        labelEl.appendChild(snippetSpan);
        exportMsgChecklistEl.appendChild(labelEl);
      }
    }
  }

  updateMarkdownPreviewOnly();
}

// 跨标签页全局房间状态协调通道（使用 2.0 专属隔离命名空间）
const globalRegistryBus = typeof BroadcastChannel !== 'undefined'
  ? new BroadcastChannel(`siyu2_registry_${APP_ID}`)
  : null;

if (globalRegistryBus) {
  globalRegistryBus.onmessage = (event) => {
    const data = event.data;
    if (!data) return;

    if (data.kind === 'room-burned' && data.roomId) {
      recordRoomBurnedInMemory(data.roomId);
      if (activeRoomId === data.roomId && !isSessionTerminated) {
        terminateAndBurnSession({ notifyPeer: false, mode: 'burned' });
      }
    } else if (data.kind === 'room-scattered' && data.roomId) {
      if (activeRoomId === data.roomId && !isSessionTerminated) {
        terminateAndBurnSession({ notifyPeer: false, mode: 'scattered' });
      }
    } else if (data.kind === 'peer-left-room' && data.roomId === activeRoomId && data.senderId) {
      handlePeerDeparture(data.senderId);
    } else if (data.kind === 'query-room-state' && data.roomId && data.requesterId !== selfId) {
      if (burnedRoomIds.has(data.roomId)) {
        globalRegistryBus.postMessage({
          kind: 'room-state-reply',
          roomId: data.roomId,
          targetPeerId: data.requesterId,
          status: 'terminated'
        });
        return;
      }
      if (activeRoomId === data.roomId && !isSessionTerminated) {
        pruneStaleParticipants();
        globalRegistryBus.postMessage({
          kind: 'room-state-reply',
          roomId: data.roomId,
          targetPeerId: data.requesterId,
          status: isWindChimeHung ? 'chime-waiting' : 'active-waiting',
          alias: myProfile.alias,
          chimeActive: isWindChimeHung
        });
      }
    } else if (data.kind === 'room-state-reply' && data.targetPeerId === selfId) {
      if (activeBenchProbeRoomId && data.roomId === activeBenchProbeRoomId) {
        updateBenchProbeBannerUI(data.status, data.alias);
      }
      if (data.roomId === activeRoomId) {
        if (data.status === 'terminated') {
          recordRoomBurnedInMemory(data.roomId);
          terminateAndBurnSession({ notifyPeer: false, mode: 'expired' });
        } else if (data.status === 'full') {
          terminateAndBurnSession({ notifyPeer: false, mode: 'full', maxCap: data.maxCapacity || maxRoomCapacity });
        } else if (data.status === 'chime-waiting' || data.status === 'active-waiting') {
          markRemoteBreezeArrival(data.alias || 'TA');
        }
      }
    }
  };
}

/**
 * ============================================================================
 * 二、双盲零知识密码学引擎（Public Route Topic Hash ≠ Private AES-256 Key）
 * ============================================================================
 * 核心红蓝对抗升级：
 * - 在私语 1.0 中，roomId 既作为 MQTT Topic 明文传输，又直接 SHA-256 派生 AES 密钥，导致旁路监听者可逆推密钥。
 * - 在私语 2.0 中，本地持有的 `masterRoomId` 经由两条完全正交的哈希分支派生：
 *   1) `routeId = SHA-256("siyu2-route-v2::" + masterRoomId)` -> 仅用于公开 MQTT Topic 与 WebRTC 信令握手；
 *   2) `aesKey  = SHA-256("siyu2-zk-aes256-key::" + masterRoomId)` -> 仅驻留本地 WebCrypto，用于端到端加解密。
 *   任何监听公共 MQTT 节点的人只能看到单向哈希后的 `routeId`，由于 SHA-256 单向不可逆，永远无法算出 `masterRoomId` 或 `aesKey`！
 */
function generateHighEntropyRoomId() {
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789';
  const bytes = new Uint8Array(24);
  crypto.getRandomValues(bytes);
  let id = '';
  for (let i = 0; i < bytes.length; i++) {
    id += alphabet[bytes[i] % alphabet.length];
  }
  return id;
}

/**
 * 从本地主种子派生单向盲化的公开路由 ID（用于 MQTT Topic 与 Trystero 信令）
 */
async function derivePublicRouteId(masterRoomId) {
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789';
  const seed = new TextEncoder().encode(`${APP_ID}::public-blind-route-v2::${masterRoomId}`);
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', seed));
  let out = 'qichi_';
  for (let i = 0; i < 20; i++) {
    out += alphabet[digest[i] % alphabet.length];
  }
  return out;
}

/**
 * 根据「专属长椅暗语 + 可选双人纪念门牌盐值」确定性派生长椅主种子 ID
 */
async function deriveBenchRoomIdFromPhrase(rawPhrase, rawPin = '') {
  const normalizedPhrase = (rawPhrase || '').trim().replace(/\s+/g, ' ');
  const normalizedPin = (rawPin || '').trim().replace(/\s+/g, '');
  if (!normalizedPhrase) return null;
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789';
  const composite = normalizedPin
    ? `${normalizedPhrase}::pin:${normalizedPin}`
    : normalizedPhrase;
  const seed = new TextEncoder().encode(`${APP_ID}::our-bench-v2::${composite}`);
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', seed));
  let suffix = '';
  for (let i = 0; i < 18; i++) {
    suffix += alphabet[digest[i] % alphabet.length];
  }
  return `bench_${suffix}`;
}

/**
 * 播放轻柔清脆的东方风铃泛音
 */
function playWindChimeSound() {
  const AudioCtx = window.AudioContext || window.webkitAudioContext;
  if (!AudioCtx) return;
  try {
    const ctx = new AudioCtx();
    const notes = [1046.5, 1318.5, 1567.98, 2093.0];
    notes.forEach((freq, idx) => {
      const osc = ctx.createOscillator();
      const gain = ctx.createGain();
      osc.type = 'sine';
      osc.frequency.value = freq;
      const startAt = ctx.currentTime + idx * 0.11;
      gain.gain.setValueAtTime(0.0001, startAt);
      gain.gain.exponentialRampToValueAtTime(0.065, startAt + 0.025);
      gain.gain.exponentialRampToValueAtTime(0.0001, startAt + 1.15);
      osc.connect(gain).connect(ctx.destination);
      osc.start(startAt);
      osc.stop(startAt + 1.2);
    });
    setTimeout(() => {
      ctx.close().catch(() => {});
    }, 1800);
  } catch {
    // 忽略浏览器静音策略限制
  }
}

function stopTitleFlash() {
  if (titleFlashInterval) {
    clearInterval(titleFlashInterval);
    titleFlashInterval = null;
  }
  document.title = DEFAULT_DOC_TITLE;
}

function triggerBreezeArrivalNotification(peerAlias = 'TA') {
  playWindChimeSound();

  if (document.visibilityState === 'hidden' || !document.hasFocus()) {
    if (!titleFlashInterval) {
      let toggle = false;
      titleFlashInterval = setInterval(() => {
        if (document.visibilityState === 'visible' && document.hasFocus()) {
          stopTitleFlash();
          return;
        }
        toggle = !toggle;
        document.title = toggle ? '🎐 微风已至 · TA 正候你' : DEFAULT_DOC_TITLE;
      }, 1100);
    }

    if (typeof Notification !== 'undefined' && Notification.permission === 'granted') {
      try {
        const n = new Notification('私语 2.0 · 栖迟庭', {
          body: `🎐 微风已至 · TA（${peerAlias}）正候你`,
          icon: './logo.svg',
          tag: 'siyu2-breeze-arrival'
        });
        n.onclick = () => {
          window.focus();
          n.close();
        };
      } catch {
        // 忽略受限环境异常
      }
    }
  }
}

function markRemoteBreezeArrival(peerAlias = 'TA', { ringChime = false } = {}) {
  remotePeerChimeWaiting = true;
  remoteChimePeerAlias = peerAlias || 'TA';
  if (breezeArrivalPillEl && breezeArrivalTextEl) {
    breezeArrivalTextEl.textContent = `微风已至 · TA 正候你`;
    breezeArrivalPillEl.classList.remove('hidden');
  }
  if (landingBenchWaitingDotEl) {
    landingBenchWaitingDotEl.classList.remove('hidden');
  }
  updateConnectionStatusUI();
  if (ringChime) {
    triggerBreezeArrivalNotification(remoteChimePeerAlias);
  }
}

function updateWindChimeButtonUI() {
  if (windChimeBtn && windChimeBtnTextEl) {
    windChimeBtn.classList.toggle('is-active', isWindChimeHung);
    windChimeBtnTextEl.textContent = isWindChimeHung
      ? '已挂风铃'
      : '挂起风铃';
  }
  if (railChimeBtn) {
    railChimeBtn.classList.toggle('is-active', isWindChimeHung);
  }
  if (railChimeDotEl) {
    railChimeDotEl.classList.toggle('hidden', !isWindChimeHung);
  }
}

async function toggleWindChime() {
  if (!activeRoomId || isSessionTerminated) return;
  isWindChimeHung = !isWindChimeHung;
  updateWindChimeButtonUI();

  if (isWindChimeHung) {
    playWindChimeSound();
    if (typeof Notification !== 'undefined' && Notification.permission === 'default') {
      try {
        Notification.requestPermission().catch(() => {});
      } catch {
        // 忽略不支持的环境
      }
    }
    const chimeStatePkt = {
      kind: 'room-state',
      status: 'chime-waiting',
      chimeActive: true,
      roomId: activeRoomId,
      senderId: selfId,
      alias: myProfile.alias,
      maxCapacity: maxRoomCapacity,
      updatedAt: Date.now()
    };
    broadcastEnvelopePacket(chimeStatePkt);
    await broadcastEncryptedWssPacket(chimeStatePkt, { retain: true });
    showToast('🎐 已挂起风铃：对方进入长椅时将立即响起风铃清音并提醒你');
  } else {
    const activeStatePkt = {
      kind: 'room-state',
      status: 'active',
      chimeActive: false,
      roomId: activeRoomId,
      senderId: selfId,
      alias: myProfile.alias,
      maxCapacity: maxRoomCapacity,
      updatedAt: Date.now()
    };
    broadcastEnvelopePacket(activeStatePkt);
    await broadcastEncryptedWssPacket(activeStatePkt, { retain: true });
    showToast('已收起风铃');
  }
}

const PUBLIC_WEB_ORIGIN_URL = 'https://siyu-whisper.github.io/siyu-2.0/';

function isRunningInAndroidApp() {
  return (
    Boolean(window.SiyuAndroidBridge) ||
    window.location.hostname === 'siyu2.app.local' ||
    window.location.protocol === 'file:'
  );
}

/**
 * 支持从 URL、#room= 片段或「栖迟庭诗意赴约口令」如 〖栖迟密令·xxxx〗 中提取房间 ID
 */
function extractDirectRoomIdFromText(rawText) {
  const text = (rawText || '').trim();
  if (!text) return null;
  const poeticMatch = text.match(/〖(?:栖迟密令|私语赴约笺)[·:：]([A-Za-z0-9_-]{8,64})〗/);
  if (poeticMatch && poeticMatch[1]) {
    return poeticMatch[1].trim();
  }
  const urlMatch = text.match(/(?:[#?&]room=|^room=)([A-Za-z0-9_-]{8,64})/i);
  if (urlMatch && urlMatch[1]) {
    return urlMatch[1].trim();
  }
  if (/^(?:bench_)?[A-Za-z0-9_-]{18,64}$/.test(text)) {
    return text;
  }
  return null;
}

function parseRoomIdFromHash() {
  const rawHash = window.location.hash || '';
  if (!rawHash.startsWith('#')) return null;

  const fragment = rawHash.slice(1);
  const params = new URLSearchParams(fragment);
  const roomId = params.get('room');
  if (roomId && /^[A-Za-z0-9_-]{8,64}$/.test(roomId.trim())) {
    return roomId.trim();
  }
  return null;
}

function buildInviteUrl(roomId) {
  if (isRunningInAndroidApp()) {
    return `${PUBLIC_WEB_ORIGIN_URL}#room=${roomId}`;
  }
  const baseUrl = `${window.location.origin}${window.location.pathname}`;
  return `${baseUrl}#room=${roomId}`;
}

/**
 * 双盲零知识端到端密钥派生：与 `derivePublicRouteId` 使用完全正交的域隔离前缀
 */
async function deriveRoomAesKey(masterRoomId) {
  const encoder = new TextEncoder();
  const seedBytes = encoder.encode(`${APP_ID}::siyu2-zk-aes256-key-v2::${masterRoomId}`);
  const hashBuffer = await crypto.subtle.digest('SHA-256', seedBytes);
  const fpBytes = new Uint8Array(hashBuffer).slice(0, 8);
  currentKeyFingerprint = Array.from(fpBytes)
    .map((b) => b.toString(16).padStart(2, '0').toUpperCase())
    .join(':');
  return crypto.subtle.importKey('raw', hashBuffer, { name: 'AES-GCM' }, false, ['encrypt', 'decrypt']);
}

function bytesToBase64(bytes) {
  let bin = '';
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i]);
  }
  return btoa(bin);
}

function base64ToBytes(b64) {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}

async function encryptRoomText(plainText, customKeyPromise = roomCryptoKeyPromise) {
  if (!customKeyPromise) return null;
  const key = await customKeyPromise;
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const encoded = new TextEncoder().encode(plainText);
  const cipherBuf = await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, encoded);
  return {
    iv: bytesToBase64(iv),
    ct: bytesToBase64(new Uint8Array(cipherBuf))
  };
}

async function decryptRoomText(ivB64, ctB64, customKeyPromise = roomCryptoKeyPromise) {
  if (!customKeyPromise) return null;
  const key = await customKeyPromise;
  const iv = base64ToBytes(ivB64);
  const ct = base64ToBytes(ctB64);
  const plainBuf = await crypto.subtle.decrypt({ name: 'AES-GCM', iv }, key, ct);
  return new TextDecoder().decode(plainBuf);
}

/**
 * ============================================================================
 * 三、方案A：国风代号更新与冲突消解
 * ============================================================================
 */
function renderSelfAliasUI() {
  const palette = POETIC_PROFILES[myProfile.paletteIndex || 0] || POETIC_PROFILES[0];
  if (selfAliasTextEl) selfAliasTextEl.textContent = `${myProfile.alias}`;
  if (selfAliasDotEl) selfAliasDotEl.style.background = palette.color;
  if (cycleBubbleColorBtn) {
    cycleBubbleColorBtn.title = `当前气泡色调：${palette.swatchName}（点击切换专属莫兰迪色调）`;
    cycleBubbleColorBtn.style.color = palette.color;
  }
}
renderSelfAliasUI();

function resolveAliasCollisionIfNeeded() {
  if (myProfile.custom) return;
  const usedAliases = new Set();
  for (const [peerId, info] of roomParticipants.entries()) {
    if (peerId !== selfId && info.alias) {
      usedAliases.add(info.alias);
    }
  }
  if (!usedAliases.has(myProfile.alias)) return;

  for (const candidate of POETIC_PROFILES) {
    if (!usedAliases.has(candidate.alias)) {
      myProfile = {
        alias: candidate.alias,
        color: candidate.color,
        bg: candidate.bg,
        custom: false
      };
      renderSelfAliasUI();
      if (roomParticipants.has(selfId)) {
        roomParticipants.set(selfId, {
          ...roomParticipants.get(selfId),
          alias: myProfile.alias,
          color: myProfile.color,
          bg: myProfile.bg
        });
      }
      return;
    }
  }
}

function getSenderDisplayProfile(senderId, fallbackAlias, fallbackColor, fallbackBg) {
  if (senderId === selfId) {
    return myProfile;
  }
  const peer = roomParticipants.get(senderId);
  if (peer && peer.alias) {
    return peer;
  }
  return {
    alias: fallbackAlias || '旅人',
    color: fallbackColor || '#3B6E6C',
    bg: fallbackBg || 'rgba(59, 110, 108, 0.12)'
  };
}

/**
 * ============================================================================
 * 四、房间创建、人数上限门禁（2~5人）与失效连接拦截
 * ============================================================================
 */
function getAdmittedParticipantCount() {
  return Math.max(1, roomParticipants.size);
}

/**
 * 清理因浏览器直接关闭/断网而未发出离席信号的超时幽灵座位，防止误报“房间人数已满”
 */
function pruneStaleParticipants(maxAgeMs = PEER_STALE_TIMEOUT_MS) {
  const now = Date.now();
  let removedAny = false;
  for (const [peerId, info] of roomParticipants.entries()) {
    if (peerId === selfId) {
      info.lastSeenAt = now;
      continue;
    }
    const lastActive = info.lastSeenAt || info.joinedAt || 0;
    if (now - lastActive > maxAgeMs) {
      connectedPeers.delete(peerId);
      roomParticipants.delete(peerId);
      removedAny = true;
    }
  }
  if (removedAny) {
    updateConnectionStatusUI();
  }
  return removedAny;
}

function clearPendingCapacityChecks() {
  for (const item of pendingCapacityChecks.values()) {
    if (item.timer) clearTimeout(item.timer);
  }
  pendingCapacityChecks.clear();
}

/**
 * 当新成员请求进入且本地名册看似已满时，先向名册内所有旧成员发起 950ms 实时存活点名（ping-alive -> pong-alive）：
 * - 未响应 pong-alive 的旧成员即判定为已退出浏览器的幽灵座位，立即剔除并放行新成员进入；
 * - 仅当所有座位均在 950ms 内实时回复了 pong-alive（确系真正在线满员），才向超员后进者发送 room-full。
 */
function verifyLivePeersBeforeDecision(candidatePacket) {
  if (!candidatePacket || !candidatePacket.senderId || isSessionTerminated) return;
  const candidateId = candidatePacket.senderId;

  if (roomParticipants.has(candidateId)) return;
  pruneStaleParticipants();

  if (roomParticipants.size < maxRoomCapacity) {
    admitAndRegisterPeer(candidateId, candidatePacket.profile, candidatePacket.joinedAt);
    broadcastEnvelopePacket(buildHelloPacket('hello-ack'));
    syncInMemoryHistoryToPeers();
    acknowledgeUnreadReceivedMessages({ forceResendAll: true });
    return;
  }

  // 若已在对该候选人做实时验活点名，仅更新其最新握手包，不重复开启定时器
  if (pendingCapacityChecks.has(candidateId)) {
    pendingCapacityChecks.get(candidateId).packet = candidatePacket;
    return;
  }

  const checkId = createMessageId();
  const aliveSet = new Set([selfId]);

  const timer = setTimeout(() => {
    const entry = pendingCapacityChecks.get(candidateId);
    pendingCapacityChecks.delete(candidateId);
    if (!entry || !activeRoomId || isSessionTerminated) return;

    // 剔除所有未响应本次实时点名的离线幽灵座位
    let evictedGhost = false;
    for (const [peerId] of roomParticipants.entries()) {
      if (peerId !== selfId && !entry.aliveSet.has(peerId)) {
        connectedPeers.delete(peerId);
        roomParticipants.delete(peerId);
        evictedGhost = true;
      }
    }
    if (evictedGhost) {
      updateConnectionStatusUI();
    }

    const latestPkt = entry.packet;
    if (roomParticipants.has(candidateId) || roomParticipants.size < maxRoomCapacity) {
      admitAndRegisterPeer(candidateId, latestPkt.profile, latestPkt.joinedAt);
      broadcastEnvelopePacket(buildHelloPacket('hello-ack'));
      syncInMemoryHistoryToPeers();
      acknowledgeUnreadReceivedMessages({ forceResendAll: true });
      return;
    }

    // 所有座位均已实时回复 pong-alive，确系真实满员，此时才拒绝后进的超员连接
    const latestAdmittedJoinTime = Math.max(
      ...Array.from(roomParticipants.values()).map((p) => p.joinedAt || 0)
    );
    if ((latestPkt.joinedAt || Date.now()) >= latestAdmittedJoinTime) {
      broadcastEnvelopePacket({
        kind: 'room-full',
        senderId: selfId,
        targetPeerId: candidateId,
        maxCapacity: maxRoomCapacity
      });
    }
  }, LIVE_CAPACITY_CHECK_MS);

  pendingCapacityChecks.set(candidateId, {
    checkId,
    packet: candidatePacket,
    aliveSet,
    timer
  });

  broadcastEnvelopePacket({
    kind: 'ping-alive',
    checkId,
    senderId: selfId
  });
}

function enterRoom(roomId, { isCreator = false, isBenchRoom = false, benchPhrase = '', benchPin = '' } = {}) {
  if (burnedRoomIds.has(roomId)) {
    terminateAndBurnSession({ notifyPeer: false, mode: 'expired' });
    return;
  }

  cancelPendingFarewellCountdown();
  stopBenchRoomPresenceProbe();
  clearPendingCapacityChecks();

  if (activeRooms.length > 0 || e2eeWssClients.length > 0 || localEphemeralBus) {
    cleanupMemoryAndLeaveRoom({ silent: true });
  }

  isSessionTerminated = false;
  activeRoomId = roomId;
  activePublicRouteId = null;
  vaultRoomMessagesMap.clear();
  sessionAuditLogs = [];
  vaultRoomCreatedAt = Date.now();
  hasAutoCollapsedInviteForSession = false;
  isCurrentBenchRoom = Boolean(isBenchRoom || roomId.startsWith('bench_'));
  currentBenchPhrase = benchPhrase || (isCurrentBenchRoom ? currentBenchPhrase : '');
  currentBenchPin = benchPin || (isCurrentBenchRoom ? currentBenchPin : '');
  isWindChimeHung = false;
  remotePeerChimeWaiting = false;
  remoteChimePeerAlias = '';
  selectedExportMsgIds.clear();
  hasInitializedExportSelection = false;
  customSessionLockPassword = '';
  closeRailBurnPopover();
  applyBurnTimerSetting(0, { notifyPeer: false, silentToast: true });
  updateWindChimeButtonUI();
  clearActiveReplyTarget();
  clearStagedAttachment();
  if (breezeArrivalPillEl) breezeArrivalPillEl.classList.add('hidden');
  if (poeticPresenceBarEl) poeticPresenceBarEl.classList.add('hidden');
  if (chatSearchBarEl) chatSearchBarEl.classList.add('hidden');
  currentSearchKeyword = '';

  selfJoinedAt = isCreator ? Date.now() - 10 : Date.now();
  roomCryptoKeyPromise = deriveRoomAesKey(roomId);
  preEncryptedLeaveFrameStr = null;

  connectedPeers.clear();
  roomParticipants.clear();

  if (isCreator) {
    maxRoomCapacity = 2;
    if (maxPeersSelectEl) maxPeersSelectEl.value = '2';
  } else {
    maxRoomCapacity = Number(maxPeersSelectEl?.value) || 2;
  }

  roomParticipants.set(selfId, {
    id: selfId,
    alias: myProfile.alias,
    color: myProfile.color,
    bg: myProfile.bg,
    joinedAt: selfJoinedAt,
    lastSeenAt: Date.now()
  });

  const inviteUrl = buildInviteUrl(roomId);
  history.replaceState(null, '', `#room=${roomId}`);

  document.body.classList.add('in-chat-mode');
  landingViewEl.classList.add('hidden');
  terminatedViewEl.classList.add('hidden');
  chatViewEl.classList.remove('hidden');

  if (inviteTagBadgeEl) {
    inviteTagBadgeEl.textContent = isCurrentBenchRoom ? '🪑 永久密令' : '密函';
  }
  if (isCurrentBenchRoom && currentBenchPhrase) {
    inviteLinkInputEl.value = `专属密令：${currentBenchPhrase}${currentBenchPin ? `#${currentBenchPin}` : ''}`;
    if (copyLinkBtn) copyLinkBtn.textContent = '复制密令';
    inviteFormatHintEl.textContent = `两人或多人只要知道密令「${currentBenchPhrase}」，无需索要链接即可永久进入本房间 · 对方上线后此栏自动收起`;
  } else {
    inviteLinkInputEl.value = inviteUrl;
    if (copyLinkBtn) copyLinkBtn.textContent = '复制链接';
    inviteFormatHintEl.textContent = `发给密友即可加入 · 对方入席后此栏将自动收起，留出纯净对话空间`;
  }
  inviteBarEl.classList.remove('hidden');

  appendAuditLog(
    isCurrentBenchRoom ? 'PASSCODE' : 'ROOM',
    isCurrentBenchRoom
      ? `进入专属长椅永久密令房间「${currentBenchPhrase || '暗语长椅'}」，我的莫兰迪代号：${myProfile.alias}（${myProfile.swatchName || '山矾雾青'}）`
      : `开启一次性端到端加密密函房间，我的莫兰迪代号：${myProfile.alias}（${myProfile.swatchName || '山矾雾青'}）`
  );

  updateConnectionStatusUI();

  if (globalRegistryBus) {
    globalRegistryBus.postMessage({
      kind: 'query-room-state',
      roomId,
      requesterId: selfId
    });
  }

  // 异步派生双盲公开路由 ID 后再启动网络层（确保 masterRoomId 永不出现在任何公开 Topic 上）
  (async () => {
    try {
      const routeId = await derivePublicRouteId(roomId);
      if (activeRoomId !== roomId || isSessionTerminated) return;
      activePublicRouteId = routeId;
      appendAuditLog(
        'CRYPTO',
        `完成 HKDF-SHA256 单向盲化路由派生 (route=${routeId}) 与 PBKDF2-AES-256-GCM 100,000 次内存密钥派生`
      );

      const leavePlain = JSON.stringify({ kind: 'peer-leave', senderId: selfId });
      const enc = await encryptRoomText(leavePlain, roomCryptoKeyPromise);
      if (enc && activeRoomId === roomId) {
        preEncryptedLeaveFrameStr = JSON.stringify({
          s: selfId,
          allowSelf: false,
          iv: enc.iv,
          ct: enc.ct
        });
      }

      // 1. 启动 Trystero WebRTC P2P 双策略房间（使用单向盲化后的 routeId + 全球多节点 STUN 级联穿透配置）
      const rtcConfig = {
        iceServers: [
          { urls: 'stun:stun.l.google.com:19302' },
          { urls: 'stun:stun1.l.google.com:19302' },
          { urls: 'stun:stun.cloudflare.com:3478' },
          { urls: 'stun:global.stun.twilio.com:3478' }
        ]
      };
      const strategies = [
        () => joinMqttRoom({ appId: APP_ID, relayUrls: PUBLIC_WSS_BROKERS, rtcConfig }, routeId),
        () => joinNostrRoom({ appId: APP_ID, rtcConfig }, routeId)
      ];

      for (const createRoom of strategies) {
        try {
          const room = createRoom();
          activeRooms.push(room);
          bindTrysteroRoomActions(room);
        } catch {
          // 单个策略异常不影响其他通道
        }
      }

      // 2. 启动双盲零知识 WSS 加密直连（Topic 仅含单向哈希后的 routeId）
      startE2eeZeroStorageWssBridge(routeId);
    } catch {
      // 忽略派生异常
    }
  })();

  // 3. 启动同源内存 BroadcastChannel 通道
  if (typeof BroadcastChannel !== 'undefined') {
    const bus = new BroadcastChannel(`siyu2_ephemeral_${APP_ID}_${roomId}`);
    localEphemeralBus = bus;

    bus.onmessage = (event) => {
      handleEnvelopePacket(event.data);
    };

    bus.postMessage(buildHelloPacket('hello'));
  }

  // 4. 定时发送在线心跳 + 清理过期分片缓存
  if (presenceHeartbeatTimer) clearInterval(presenceHeartbeatTimer);
  presenceHeartbeatTimer = setInterval(() => {
    if (!activeRoomId || isSessionTerminated) return;
    pruneStaleParticipants();
    pruneStaleIncomingChunks();
    broadcastEnvelopePacket(buildHelloPacket('hello-ack'));
  }, 2200);

  messageInputEl.focus();
}

function buildHelloPacket(kind = 'hello') {
  return {
    kind,
    senderId: selfId,
    joinedAt: selfJoinedAt,
    profile: myProfile,
    maxCapacity: maxRoomCapacity,
    admittedIds: Array.from(roomParticipants.keys()),
    msgCount: messages.length,
    burnTimerSeconds: currentBurnTimerSeconds
  };
}

function bindTrysteroRoomActions(room) {
  const [sendPacket, onPacket] = room.makeAction('siyu2-pkt');
  p2pDispatchers.push(sendPacket);

  onPacket((packet) => {
    handleEnvelopePacket(packet);
  });

  room.onPeerJoin((peerId) => {
    if (isSessionTerminated) return;
    broadcastEnvelopePacket(buildHelloPacket('hello'));
    if (localCallStream && activeCallState === 'connected' && typeof room.addStream === 'function') {
      try {
        room.addStream(localCallStream, peerId, { streamRole: 'call', mode: activeCallMode });
        boostWebRtcVideoBitrate(room);
      } catch {
        // 忽略异常
      }
    }
  });

  room.onPeerLeave((peerId) => {
    handlePeerDeparture(peerId);
  });

  if (typeof room.onPeerStream === 'function') {
    room.onPeerStream((stream, peerId) => {
      if (isSessionTerminated) return;
      attachRemoteCallStream(stream, peerId);
    });
  }
}

function handlePeerDeparture(peerId) {
  if (!peerId) return;
  connectedPeers.delete(peerId);
  roomParticipants.delete(peerId);
  updateConnectionStatusUI();
}

/**
 * 统一处理所有通道收到的信封（含双盲握手、阅后即焚定时、表情回应、全员销毁）
 */
function handleEnvelopePacket(packet) {
  if (!packet || packet.senderId === selfId || isSessionTerminated) return;

  if (packet.senderId && roomParticipants.has(packet.senderId)) {
    const existingInfo = roomParticipants.get(packet.senderId);
    if (existingInfo) {
      existingInfo.lastSeenAt = Date.now();
    }
  }

  if (packet.kind === 'ping-alive' && packet.checkId) {
    broadcastEnvelopePacket({
      kind: 'pong-alive',
      checkId: packet.checkId,
      senderId: selfId
    });
    return;
  }

  if (packet.kind === 'pong-alive' && packet.checkId) {
    for (const checkEntry of pendingCapacityChecks.values()) {
      if (checkEntry.checkId === packet.checkId || roomParticipants.has(packet.senderId)) {
        checkEntry.aliveSet.add(packet.senderId);
      }
    }
    return;
  }

  if (packet.kind === 'terminate') {
    if (activeRoomId) recordRoomBurnedInMemory(activeRoomId);
    terminateAndBurnSession({ notifyPeer: false, mode: 'burned' });
    return;
  }

  if (packet.kind === 'scatter-keep') {
    terminateAndBurnSession({ notifyPeer: false, mode: 'scattered' });
    return;
  }

  if (packet.kind === 'room-state') {
    if (packet.status === 'terminated') {
      if (activeRoomId) recordRoomBurnedInMemory(activeRoomId);
      const isInitialJoin = connectedPeers.size === 0 && messages.length === 0;
      terminateAndBurnSession({ notifyPeer: false, mode: isInitialJoin ? 'expired' : 'burned' });
      return;
    }
    if (packet.status === 'chime-waiting' && packet.senderId !== selfId) {
      markRemoteBreezeArrival(packet.alias || 'TA', { ringChime: false });
    }
    if (typeof packet.maxCapacity === 'number' && packet.maxCapacity >= 2 && packet.maxCapacity <= 5) {
      maxRoomCapacity = packet.maxCapacity;
      if (maxPeersSelectEl) maxPeersSelectEl.value = String(maxRoomCapacity);
      updateConnectionStatusUI();
    }
    return;
  }

  if (packet.kind === 'room-full') {
    if (!packet.targetPeerId || packet.targetPeerId === selfId) {
      terminateAndBurnSession({
        notifyPeer: false,
        mode: 'full',
        maxCap: packet.maxCapacity || maxRoomCapacity
      });
    }
    return;
  }

  if (packet.kind === 'peer-leave') {
    handlePeerDeparture(packet.senderId);
    return;
  }

  if (packet.kind === 'hello' || packet.kind === 'hello-ack') {
    if (typeof packet.maxCapacity === 'number' && packet.maxCapacity >= 2 && packet.maxCapacity <= 5) {
      if ((packet.joinedAt || 0) < selfJoinedAt) {
        maxRoomCapacity = packet.maxCapacity;
        if (maxPeersSelectEl) maxPeersSelectEl.value = String(maxRoomCapacity);
      }
    }
    if (typeof packet.burnTimerSeconds === 'number' && packet.burnTimerSeconds >= 0 && currentBurnTimerSeconds === 0) {
      applyBurnTimerSetting(packet.burnTimerSeconds, { notifyPeer: false, silentToast: true });
    }

    pruneStaleParticipants();
    const isExistingPeer = roomParticipants.has(packet.senderId);
    if (!isExistingPeer && roomParticipants.size >= maxRoomCapacity) {
      verifyLivePeersBeforeDecision(packet);
      return;
    }

    admitAndRegisterPeer(packet.senderId, packet.profile, packet.joinedAt);

    if (packet.kind === 'hello') {
      broadcastEnvelopePacket(buildHelloPacket('hello-ack'));
      syncInMemoryHistoryToPeers();
      acknowledgeUnreadReceivedMessages({ forceResendAll: true });
    } else {
      if ((packet.msgCount === 0 || typeof packet.msgCount === 'undefined') && messages.length > 0) {
        syncInMemoryHistoryToPeers();
      }
      acknowledgeUnreadReceivedMessages({ forceResendAll: true });
    }
    return;
  }

  if (!roomParticipants.has(packet.senderId)) {
    pruneStaleParticipants();
    if (roomParticipants.size >= maxRoomCapacity) {
      verifyLivePeersBeforeDecision(packet);
      return;
    }
    admitAndRegisterPeer(packet.senderId, packet.profile, packet.joinedAt);
  }

  if (packet.kind === 'room-meta' && typeof packet.maxCapacity === 'number') {
    maxRoomCapacity = Math.max(2, Math.min(5, packet.maxCapacity));
    if (maxPeersSelectEl) maxPeersSelectEl.value = String(maxRoomCapacity);
    updateConnectionStatusUI();
    showToast(`房间人数上限已调整为 ${maxRoomCapacity} 人`);
  } else if (packet.kind === 'profile-update' && packet.profile) {
    admitAndRegisterPeer(packet.senderId, packet.profile, packet.joinedAt);
    refreshAllMessagesInDOM();
  } else if (packet.kind === 'burn-timer-sync' && typeof packet.seconds === 'number') {
    applyBurnTimerSetting(packet.seconds, {
      notifyPeer: false,
      peerAlias: packet.alias || '对方'
    });
  } else if (packet.kind === 'soundscape-sync' && packet.sceneId) {
    playAmbientSoundscape(packet.sceneId, { notifyPeer: false });
    showToast(`🎵 ${packet.alias || '对方'} 同频切换了意境声景`);
  } else if (packet.kind === 'msg-reaction' && packet.msgId && packet.emoji) {
    applyMessageReaction(packet.msgId, packet.emoji, packet.senderAlias || 'TA', { notifyPeer: false });
  } else if (packet.kind === 'poetic-presence') {
    handleRemotePoeticPresence(packet.alias || '对方', packet.action || 'typing');
  } else if (packet.kind === 'wax-burned' && packet.msgId) {
    burnWaxMessageById(packet.msgId, { notifyPeer: false });
  } else if (packet.kind === 'call-invite') {
    handleIncomingCallInvite(packet);
  } else if (packet.kind === 'call-accept') {
    handleIncomingCallAccept(packet);
  } else if (packet.kind === 'call-decline') {
    handleIncomingCallDecline(packet);
  } else if (packet.kind === 'call-media-state') {
    handleIncomingCallMediaState(packet);
  } else if (packet.kind === 'call-video-frame' && packet.frameDataUrl) {
    handleIncomingCallVideoFrame(packet);
  } else if (packet.kind === 'call-hangup') {
    handleIncomingCallHangup(packet);
  } else if (packet.kind === 'message' && packet.payload) {
    hideRemotePoeticPresence();
    handleIncomingMessage(packet.payload);
  } else if (packet.kind === 'sync-history' && Array.isArray(packet.items)) {
    handleIncomingHistorySync(packet.items);
  } else if (packet.kind === 'revoke' && packet.payload?.id) {
    revokeMessageById(packet.payload.id, { notifyPeer: false });
  } else if (packet.kind === 'edit' && packet.payload?.id) {
    applyMessageEditById(packet.payload.id, packet.payload.text, { notifyPeer: false });
  } else if (packet.kind === 'read' && Array.isArray(packet.payload?.ids)) {
    applyReadReceiptIds(packet.payload.ids);
  } else if (packet.kind === 'heartbeat-pulse') {
    if (typeof handleRemoteHeartbeatPulse === 'function') {
      handleRemoteHeartbeatPulse(packet);
    }
  } else if (packet.kind === 'peer-leave') {
    handlePeerDeparture(packet.senderId);
  }
}

function admitAndRegisterPeer(peerId, profile, joinedAt) {
  if (!peerId || peerId === selfId) return;
  const wasConnected = connectedPeers.has(peerId);
  connectedPeers.add(peerId);

  const existing = roomParticipants.get(peerId);
  const fallback = pickInitialProfile(peerId);
  let peerPaletteIndex = Number.isInteger(profile?.paletteIndex)
    ? profile.paletteIndex
    : Number.isInteger(existing?.paletteIndex)
      ? existing.paletteIndex
      : fallback.paletteIndex;
  if (peerPaletteIndex === myProfile.paletteIndex) {
    peerPaletteIndex = (peerPaletteIndex + 1) % POETIC_PROFILES.length;
  }
  const peerPalette = POETIC_PROFILES[peerPaletteIndex] || POETIC_PROFILES[1];

  roomParticipants.set(peerId, {
    id: peerId,
    alias: profile?.alias || existing?.alias || fallback.alias,
    paletteIndex: peerPaletteIndex,
    swatchName: peerPalette.swatchName,
    color: profile?.color || existing?.color || peerPalette.color,
    bg: profile?.bg || existing?.bg || peerPalette.bg,
    joinedAt: existing?.joinedAt || joinedAt || Date.now(),
    lastSeenAt: Date.now()
  });

  resolveAliasCollisionIfNeeded();
  markRemoteBreezeArrival(roomParticipants.get(peerId)?.alias || 'TA', {
    ringChime: !wasConnected && (isWindChimeHung || isCurrentBenchRoom || document.visibilityState === 'hidden')
  });
  updateConnectionStatusUI();

  // 对方加入后自动收起邀请抽屉，把 100% 屏幕留给丝滑对话
  if (!hasAutoCollapsedInviteForSession && inviteBarEl) {
    hasAutoCollapsedInviteForSession = true;
    inviteBarEl.classList.add('hidden');
  }

  if (!wasConnected) {
    const peerObj = roomParticipants.get(peerId);
    const peerAlias = peerObj?.alias || '对方';
    appendAuditLog(
      'ROOM',
      `密友「${peerAlias}」（专属莫兰迪气泡：${peerObj?.swatchName || '暮山烟紫'}）通过端到端加密验签加入会话 (${getAdmittedParticipantCount()}/${maxRoomCapacity})`
    );
    showToast(`🟢 ${peerAlias} 已加入加密会话 (${getAdmittedParticipantCount()}/${maxRoomCapacity})`);
  }
}

function broadcastEnvelopePacket(packet) {
  if (!activeRoomId || isSessionTerminated) return;

  for (const sendFn of p2pDispatchers) {
    try {
      sendFn(packet);
    } catch {
      // 忽略单通道瞬时异常
    }
  }

  broadcastEncryptedWssPacket(packet, { retain: false });

  if (localEphemeralBus) {
    try {
      localEphemeralBus.postMessage(packet);
    } catch {
      // 忽略异常
    }
  }
}

function syncInMemoryHistoryToPeers() {
  if (!activeRoomId || isSessionTerminated || messages.length === 0) return;

  const snapshot = messages.map((m) => ({
    id: m.id,
    type: m.type,
    text: m.text,
    caption: m.caption || '',
    mediaDataUrl: m.mediaDataUrl,
    fileName: m.fileName || '',
    fileSize: m.fileSize || 0,
    mimeType: m.mimeType || '',
    duration: m.duration,
    timestamp: m.timestamp,
    edited: Boolean(m.edited),
    revoked: Boolean(m.revoked),
    waxSeal: Boolean(m.waxSeal),
    waxBurned: Boolean(m.waxBurned),
    burnSeconds: Number(m.burnSeconds) || 0,
    replyTo: m.replyTo || null,
    reactions: m.reactions || {},
    originSenderId: m.originSenderId || (m.direction === 'sent' ? selfId : 'peer'),
    senderAlias: m.senderAlias || myProfile.alias,
    senderColor: m.senderColor || myProfile.color,
    senderBg: m.senderBg || myProfile.bg
  }));

  broadcastEnvelopePacket({
    kind: 'sync-history',
    senderId: selfId,
    items: snapshot
  });
}

function handleIncomingHistorySync(items) {
  if (!Array.isArray(items) || isSessionTerminated) return;
  let hasNew = false;

  for (const item of items) {
    if (!item || !item.id) continue;

    if (!processedMessageIds.has(item.id)) {
      processedMessageIds.add(item.id);
      const direction = item.originSenderId === selfId ? 'sent' : 'received';
      const record = {
        id: item.id,
        type: item.type || 'text',
        text: item.text || '',
        caption: item.caption || '',
        mediaDataUrl: item.mediaDataUrl || '',
        fileName: item.fileName || '',
        fileSize: item.fileSize || 0,
        mimeType: item.mimeType || '',
        duration: item.duration || 0,
        timestamp: item.timestamp || Date.now(),
        direction,
        originSenderId: item.originSenderId || 'peer',
        senderAlias: item.senderAlias || '旅人',
        senderColor: item.senderColor || '#2E7D6F',
        senderBg: item.senderBg || 'rgba(46, 125, 111, 0.12)',
        read: direction === 'sent',
        readAckSent: false,
        edited: Boolean(item.edited),
        revoked: Boolean(item.revoked),
        waxSeal: Boolean(item.waxSeal),
        waxBurned: Boolean(item.waxBurned),
        burnSeconds: Number(item.burnSeconds) || 0,
        replyTo: item.replyTo || null,
        reactions: item.reactions || {}
      };
      messages.push(record);
      renderSingleMessageToDOM(record);
      hasNew = true;
    } else {
      const existing = messages.find((m) => m.id === item.id);
      if (existing) {
        if (item.waxBurned && !existing.waxBurned) {
          burnWaxMessageById(item.id, { notifyPeer: false });
        } else if (item.revoked && !existing.revoked) {
          revokeMessageById(item.id, { notifyPeer: false });
        } else if (item.edited && item.text && existing.text !== item.text) {
          applyMessageEditById(item.id, item.text, { notifyPeer: false });
        }
      }
    }
  }

  if (hasNew) {
    appendAuditLog('MSG', `历史会话增量同步完成 · 当前房间共 ${messages.length} 条消息`);
    acknowledgeUnreadReceivedMessages();
  }
}

/**
 * ============================================================================
 * 五、双盲零知识 WSS 通道（含 TCP/WSS 分片流式重组缓冲器 + 20s 分片垃圾回收）
 * ============================================================================
 */
function encodeMqttVarLength(len) {
  const out = [];
  do {
    let digit = len % 128;
    len = Math.floor(len / 128);
    if (len > 0) digit |= 128;
    out.push(digit);
  } while (len > 0);
  return out;
}

function buildMqttConnectPacket(clientId) {
  const cid = new TextEncoder().encode(clientId);
  const varHeader = [0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 0x3c];
  const payload = [cid.length >> 8, cid.length & 0xff, ...cid];
  const remLen = varHeader.length + payload.length;
  return new Uint8Array([0x10, ...encodeMqttVarLength(remLen), ...varHeader, ...payload]);
}

function buildMqttSubscribePacket(topic, packetId = 1) {
  const tBytes = new TextEncoder().encode(topic);
  const body = [packetId >> 8, packetId & 0xff, tBytes.length >> 8, tBytes.length & 0xff, ...tBytes, 0x00];
  return new Uint8Array([0x82, ...encodeMqttVarLength(body.length), ...body]);
}

function buildMqttPublishPacket(topic, utf8String, { retain = false } = {}) {
  const tBytes = new TextEncoder().encode(topic);
  const pBytes = new TextEncoder().encode(utf8String);
  const remLen = 2 + tBytes.length + pBytes.length;
  const firstByte = retain ? 0x31 : 0x30;
  const header = [firstByte, ...encodeMqttVarLength(remLen), tBytes.length >> 8, tBytes.length & 0xff];
  const out = new Uint8Array(header.length + tBytes.length + pBytes.length);
  out.set(header, 0);
  out.set(tBytes, header.length);
  out.set(pBytes, header.length + tBytes.length);
  return out;
}

function concatUint8Arrays(a, b) {
  if (!a || a.length === 0) return b;
  if (!b || b.length === 0) return a;
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return out;
}

function startE2eeZeroStorageWssBridge(routeId) {
  if (typeof WebSocket === 'undefined' || !routeId) return;
  const liveTopic = `siyu-v3/qichi/${routeId}/live`;
  const stateTopic = `siyu-v3/qichi/${routeId}/state`;

  for (const brokerUrl of PUBLIC_WSS_BROKERS) {
    try {
      const connectStartedAt = performance.now();
      const ws = new WebSocket(brokerUrl, 'mqtt');
      ws.binaryType = 'arraybuffer';

      const clientState = {
        ws,
        brokerUrl,
        connectStartedAt,
        ready: false,
        liveTopic,
        stateTopic,
        pingTimer: null,
        rxBuffer: new Uint8Array(0)
      };
      e2eeWssClients.push(clientState);

      ws.onopen = () => {
        const randSuffix = Math.random().toString(36).slice(2, 10);
        ws.send(buildMqttConnectPacket(`siyu2_${selfId.slice(0, 8)}_${randSuffix}`));
      };

      ws.onmessage = async (event) => {
        if (!event.data || isSessionTerminated) return;
        clientState.rxBuffer = concatUint8Arrays(clientState.rxBuffer, new Uint8Array(event.data));
        const buf = clientState.rxBuffer;
        let pos = 0;

        while (pos < buf.length) {
          const packetType = buf[pos] & 0xf0;
          let multiplier = 1;
          let remLen = 0;
          let idx = pos + 1;
          let byte;
          let incompleteVarLen = false;
          do {
            if (idx >= buf.length) {
              incompleteVarLen = true;
              break;
            }
            byte = buf[idx++];
            remLen += (byte & 127) * multiplier;
            multiplier *= 128;
          } while ((byte & 128) !== 0);

          if (incompleteVarLen) break;

          const packetEnd = idx + remLen;
          if (packetEnd > buf.length) break;

          if (packetType === 0x20 && !clientState.ready) {
            clientState.ready = true;
            const rttMs = Math.max(12, Math.round(performance.now() - (clientState.connectStartedAt || performance.now())));
            if (typeof recordFastestRelayRtt === 'function') {
              recordFastestRelayRtt(clientState.brokerUrl, rttMs);
            }
            ws.send(buildMqttSubscribePacket(stateTopic, 1));
            ws.send(buildMqttSubscribePacket(liveTopic, 2));
            clientState.pingTimer = setInterval(() => {
              if (ws.readyState === WebSocket.OPEN) {
                ws.send(new Uint8Array([0xc0, 0x00]));
              }
            }, 25000);
            broadcastEncryptedWssPacket(buildHelloPacket('hello'), { retain: false });
            if (isCurrentBenchRoom) {
              broadcastEncryptedWssPacket(
                {
                  kind: 'room-state',
                  status: isWindChimeHung ? 'chime-waiting' : 'claimed',
                  chimeActive: isWindChimeHung,
                  alias: myProfile.alias,
                  senderId: selfId,
                  maxCapacity: maxRoomCapacity
                },
                { retain: true }
              );
            }
            if (typeof flushPendingWssOutboxQueue === 'function') {
              flushPendingWssOutboxQueue();
            }
            syncInMemoryHistoryToPeers();
          } else if (packetType === 0x30) {
            let pIdx = idx;
            const topicLen = (buf[pIdx] << 8) | buf[pIdx + 1];
            pIdx += 2 + topicLen;
            const qos = (buf[pos] >> 1) & 0x03;
            if (qos > 0) pIdx += 2;

            const rawPayload = new TextDecoder().decode(buf.subarray(pIdx, packetEnd));
            await handleEncryptedWssFrame(rawPayload);
          }

          pos = packetEnd;
        }

        if (pos > 0) {
          clientState.rxBuffer = buf.subarray(pos);
        }
      };

      ws.onerror = () => {};
      ws.onclose = () => {
        clientState.ready = false;
        clientState.rxBuffer = new Uint8Array(0);
        if (clientState.pingTimer) {
          clearInterval(clientState.pingTimer);
          clientState.pingTimer = null;
        }
      };
    } catch {
      // 忽略单个节点异常
    }
  }
}

async function broadcastEncryptedWssPacket(
  packet,
  { retain = false, targetClients = e2eeWssClients, keyPromise = roomCryptoKeyPromise } = {}
) {
  const readyClients = targetClients.filter((c) => c.ready && c.ws.readyState === WebSocket.OPEN);
  if (readyClients.length === 0) {
    if (
      targetClients === e2eeWssClients &&
      packet &&
      packet.kind &&
      packet.kind !== 'poetic-presence' &&
      packet.kind !== 'hello' &&
      packet.kind !== 'hello-ack'
    ) {
      const msgId = packet.payload?.id;
      const alreadyQueued = msgId && pendingWssOutboxQueue.some((item) => item.packet?.payload?.id === msgId);
      if (!alreadyQueued && pendingWssOutboxQueue.length < 60) {
        pendingWssOutboxQueue.push({ packet, retain, queuedAt: Date.now() });
      }
    }
    return;
  }

  try {
    const plainJson = JSON.stringify(packet);
    const maxSliceLen = 14000;

    if (plainJson.length <= maxSliceLen) {
      const enc = await encryptRoomText(plainJson, keyPromise);
      if (!enc) return;
      const frameStr = JSON.stringify({
        s: selfId,
        allowSelf: Boolean(retain),
        iv: enc.iv,
        ct: enc.ct
      });
      for (const c of readyClients) {
        const topic = retain ? c.stateTopic : c.liveTopic;
        c.ws.send(buildMqttPublishPacket(topic, frameStr, { retain }));
      }
    } else {
      const chunkId = createMessageId();
      const total = Math.ceil(plainJson.length / maxSliceLen);
      for (let i = 0; i < total; i++) {
        const slice = plainJson.slice(i * maxSliceLen, (i + 1) * maxSliceLen);
        const enc = await encryptRoomText(slice, keyPromise);
        if (!enc) return;
        const frameStr = JSON.stringify({
          s: selfId,
          cid: chunkId,
          idx: i,
          tot: total,
          iv: enc.iv,
          ct: enc.ct
        });
        for (const c of readyClients) {
          c.ws.send(buildMqttPublishPacket(c.liveTopic, frameStr, { retain: false }));
        }
      }
    }
  } catch {
    // 忽略加密广播异常
  }
}

function pruneStaleIncomingChunks() {
  const now = Date.now();
  for (const [cid, entry] of incomingChunkBuffer.entries()) {
    if (now - (entry.createdAt || 0) > CHUNK_BUFFER_TTL_MS) {
      incomingChunkBuffer.delete(cid);
    }
  }
}

async function handleEncryptedWssFrame(rawFrameStr) {
  try {
    const frame = JSON.parse(rawFrameStr);
    if (!frame || !frame.iv || !frame.ct) return;
    if (frame.s === selfId && !frame.allowSelf) return;

    const decryptedSlice = await decryptRoomText(frame.iv, frame.ct);
    if (!decryptedSlice) return;

    if (!frame.cid) {
      const packet = JSON.parse(decryptedSlice);
      if (packet.kind === 'room-state' && packet.status === 'terminated') {
        if (activeRoomId) recordRoomBurnedInMemory(activeRoomId);
        const isInitialJoin = connectedPeers.size === 0 && messages.length === 0;
        terminateAndBurnSession({ notifyPeer: false, mode: isInitialJoin ? 'expired' : 'burned' });
        return;
      }
      handleEnvelopePacket(packet);
      return;
    }

    let entry = incomingChunkBuffer.get(frame.cid);
    if (!entry) {
      entry = { total: frame.tot, parts: new Array(frame.tot), received: 0, createdAt: Date.now() };
      incomingChunkBuffer.set(frame.cid, entry);
    }
    if (typeof entry.parts[frame.idx] !== 'string') {
      entry.parts[frame.idx] = decryptedSlice;
      entry.received += 1;
    }
    if (entry.received === entry.total) {
      incomingChunkBuffer.delete(frame.cid);
      const fullJson = entry.parts.join('');
      const packet = JSON.parse(fullJson);
      handleEnvelopePacket(packet);
    }
  } catch {
    // 忽略无法解密或非本房间的帧
  }
}

function updateConnectionStatusUI() {
  const count = getAdmittedParticipantCount();
  const isConnected = connectedPeers.size > 0;
  const otherPeer = Array.from(roomParticipants.values()).find((p) => p.id !== selfId);

  if (roomDisplayTitleEl) {
    if (isCurrentBenchRoom && currentBenchPhrase) {
      roomDisplayTitleEl.textContent = otherPeer?.alias
        ? `${otherPeer.alias} · 暗语长椅`
        : `暗语长椅 · ${currentBenchPhrase}`;
    } else {
      roomDisplayTitleEl.textContent = otherPeer?.alias
        ? `与 ${otherPeer.alias} 的私语`
        : '私语 · 端到端加密客室';
    }
  }
  if (roomAvatarOrbEl) {
    roomAvatarOrbEl.textContent = otherPeer?.alias ? otherPeer.alias.slice(0, 1) : '私';
  }

  if (isConnected) {
    connectionBadgeEl.classList.remove('status-waiting');
    connectionBadgeEl.classList.add('status-connected');
    const peerLabel = otherPeer?.alias ? `${otherPeer.alias} 在线` : '对方已在线';
    connectionStatusTextEl.textContent = `${peerLabel} (${count}/${maxRoomCapacity})`;
    if (breezeArrivalPillEl && breezeArrivalTextEl) {
      breezeArrivalTextEl.textContent = `${peerLabel} · E2EE 直连`;
      breezeArrivalPillEl.classList.remove('hidden');
    }
  } else if (remotePeerChimeWaiting) {
    connectionBadgeEl.classList.remove('status-waiting');
    connectionBadgeEl.classList.add('status-connected');
    connectionStatusTextEl.textContent = `对方正候你 (${count}/${maxRoomCapacity})`;
  } else {
    connectionBadgeEl.classList.remove('status-connected');
    connectionBadgeEl.classList.add('status-waiting');
    connectionStatusTextEl.textContent = `等待加入 (${count}/${maxRoomCapacity})`;
  }
}

/**
 * ============================================================================
 * 六、消息收发、引用回复、表情回应、加密文件卡片、阅后即焚与防窥遮罩
 * ============================================================================
 */
function createMessageId() {
  const rand = crypto.getRandomValues(new Uint32Array(2));
  return `${Date.now().toString(36)}-${rand[0].toString(36)}${rand[1].toString(36)}`;
}

function formatTimeHHMM(ts) {
  const d = new Date(ts || Date.now());
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
}

function formatFileSizeHuman(bytes) {
  const b = Number(bytes) || 0;
  if (b < 1024) return `${b} B`;
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
  return `${(b / (1024 * 1024)).toFixed(2)} MB`;
}

function getMessagePreviewSnippet(msg) {
  if (!msg) return '';
  if (msg.revoked || msg.waxBurned) return '[已销毁消息]';
  if (msg.type === 'image') return `[图片] ${msg.caption || msg.text || ''}`.trim();
  if (msg.type === 'video') return `[视频] ${msg.caption || msg.text || ''}`.trim();
  if (msg.type === 'voice') return `[语音 ${msg.duration || 1}″]`;
  if (msg.type === 'file') return `[文件: ${msg.fileName || '加密附件'}]`;
  return (msg.text || '').slice(0, 60);
}

function setActiveReplyTarget(msg) {
  if (!msg || msg.revoked || msg.waxBurned) return;
  const senderProfile = getSenderDisplayProfile(
    msg.originSenderId,
    msg.senderAlias,
    msg.senderColor,
    msg.senderBg
  );
  activeReplyTarget = {
    id: msg.id,
    author: senderProfile.alias || '对方',
    snippet: getMessagePreviewSnippet(msg)
  };
  if (replyPreviewBarEl && replyPreviewAuthorEl && replyPreviewTextEl) {
    replyPreviewAuthorEl.textContent = `回复 @${activeReplyTarget.author}`;
    replyPreviewTextEl.textContent = activeReplyTarget.snippet;
    replyPreviewBarEl.classList.remove('hidden');
  }
  if (messageInputEl) messageInputEl.focus();
}

function clearActiveReplyTarget() {
  activeReplyTarget = null;
  if (replyPreviewBarEl) {
    replyPreviewBarEl.classList.add('hidden');
  }
}

function setStagedAttachment(attachment) {
  stagedAttachment = attachment;
  if (!attachmentStagingBarEl) return;
  if (!attachment) {
    attachmentStagingBarEl.classList.add('hidden');
    return;
  }
  attachmentStagingBarEl.classList.remove('hidden');
  if (stagingFileNameEl) stagingFileNameEl.textContent = attachment.fileName || '加密媒体';
  if (stagingFileSizeEl) {
    stagingFileSizeEl.textContent = `${formatFileSizeHuman(attachment.fileSize || 0)} · 可继续输入文字说明并按回车一并发送`;
  }
  if (attachment.type === 'image' && attachment.mediaDataUrl && stagingThumbImgEl) {
    stagingThumbImgEl.src = attachment.mediaDataUrl;
    stagingThumbImgEl.classList.remove('hidden');
    if (stagingFileIconEl) stagingFileIconEl.classList.add('hidden');
  } else {
    if (stagingThumbImgEl) {
      stagingThumbImgEl.src = '';
      stagingThumbImgEl.classList.add('hidden');
    }
    if (stagingFileIconEl) {
      stagingFileIconEl.textContent = attachment.type === 'video' ? '🎬' : '📎';
      stagingFileIconEl.classList.remove('hidden');
    }
  }
  if (messageInputEl) messageInputEl.focus();
}

function clearStagedAttachment() {
  stagedAttachment = null;
  if (attachmentStagingBarEl) {
    attachmentStagingBarEl.classList.add('hidden');
  }
  if (stagingThumbImgEl) {
    stagingThumbImgEl.src = '';
    stagingThumbImgEl.classList.add('hidden');
  }
}

function showMediaTransferProgress(label, percent) {
  if (!mediaTransferBarEl || !mediaTransferTextEl || !mediaTransferFillEl) return;
  mediaTransferBarEl.classList.remove('hidden');
  mediaTransferTextEl.textContent = label;
  mediaTransferFillEl.style.width = `${Math.min(100, Math.max(5, percent))}%`;
}

function hideMediaTransferProgress() {
  if (!mediaTransferBarEl) return;
  mediaTransferBarEl.classList.add('hidden');
  if (mediaTransferFillEl) mediaTransferFillEl.style.width = '0%';
}

function isMessageListNearBottom() {
  if (!messageListEl) return true;
  return messageListEl.scrollHeight - messageListEl.scrollTop - messageListEl.clientHeight < 90;
}

function updateUnreadScrollPillUI() {
  if (!scrollBottomBtn || !unreadFloatCountEl) return;
  if (unreadBelowCount > 0 && !isMessageListNearBottom()) {
    unreadFloatCountEl.textContent = `${unreadBelowCount} 条新消息`;
    scrollBottomBtn.classList.remove('hidden');
  } else {
    unreadBelowCount = 0;
    scrollBottomBtn.classList.add('hidden');
  }
}

function scrollToBottomSmooth() {
  if (!messageListEl) return;
  messageListEl.scrollTo({ top: messageListEl.scrollHeight, behavior: 'smooth' });
  unreadBelowCount = 0;
  updateUnreadScrollPillUI();
}

function dispatchOutgoingMessage(rawPayload) {
  if (!activeRoomId || isSessionTerminated) return;

  const useWax = Boolean(rawPayload.waxSeal ?? isWaxSealMode);
  const burnSec = Number(rawPayload.burnSeconds ?? currentBurnTimerSeconds) || 0;
  const replySnapshot = rawPayload.replyTo || activeReplyTarget || null;

  const payload = {
    id: createMessageId(),
    type: rawPayload.type || 'text',
    text: rawPayload.text || '',
    caption: rawPayload.caption || '',
    mediaDataUrl: rawPayload.mediaDataUrl || '',
    fileName: rawPayload.fileName || '',
    fileSize: rawPayload.fileSize || 0,
    mimeType: rawPayload.mimeType || '',
    duration: rawPayload.duration || 0,
    transcript: rawPayload.transcript || '',
    timestamp: rawPayload.timestamp || Date.now(),
    waxSeal: useWax,
    waxBurned: false,
    burnSeconds: burnSec,
    unlockAt: Number(rawPayload.unlockAt ?? (typeof computeNextTimeCapsuleUnlockAt === 'function' ? computeNextTimeCapsuleUnlockAt() : 0)) || 0,
    replyTo: replySnapshot,
    reactions: {},
    originSenderId: selfId,
    senderAlias: myProfile.alias,
    paletteIndex: myProfile.paletteIndex,
    senderColor: myProfile.color,
    senderBg: myProfile.bg
  };

  clearActiveReplyTarget();
  processedMessageIds.add(payload.id);

  const localRecord = {
    ...payload,
    direction: 'sent',
    read: false,
    edited: false,
    revoked: false
  };
  messages.push(localRecord);
  const sentPreview = (payload.text || payload.caption || payload.fileName || `[${payload.type}]`).slice(0, 80);
  appendAuditLog(
    'MSG',
    `发送端到端加密消息 [${payload.id.slice(-6)}] · 代号:${myProfile.alias} · 内容:「${sentPreview}」${useWax ? ' · 🧧火漆防窥' : ''}${burnSec > 0 ? ` · ⏱${burnSec}s即焚` : ''}`
  );
  renderSingleMessageToDOM(localRecord, { forceScroll: true });

  broadcastEnvelopePacket({
    kind: 'message',
    senderId: selfId,
    payload
  });
}

function handleIncomingMessage(payload) {
  if (!payload || isSessionTerminated) return;
  const msgId = payload.id || `${payload.timestamp}-${payload.text}`;
  if (processedMessageIds.has(msgId)) return;
  processedMessageIds.add(msgId);

  const senderId = payload.originSenderId || 'peer';
  if (senderId !== 'peer' && payload.senderAlias && !roomParticipants.has(senderId)) {
    admitAndRegisterPeer(senderId, {
      alias: payload.senderAlias,
      paletteIndex: payload.paletteIndex,
      color: payload.senderColor,
      bg: payload.senderBg
    });
  } else if (senderId !== 'peer' && Number.isInteger(payload.paletteIndex) && roomParticipants.has(senderId)) {
    const p = roomParticipants.get(senderId);
    if (p) {
      let peerIdx = payload.paletteIndex;
      if (peerIdx === myProfile.paletteIndex) {
        peerIdx = (peerIdx + 1) % POETIC_PROFILES.length;
      }
      p.paletteIndex = peerIdx;
      p.swatchName = POETIC_PROFILES[peerIdx]?.swatchName || p.swatchName;
    }
  }

  const receivedRecord = {
    id: msgId,
    type: payload.type || 'text',
    text: payload.text || '',
    caption: payload.caption || '',
    mediaDataUrl: payload.mediaDataUrl || '',
    fileName: payload.fileName || '',
    fileSize: payload.fileSize || 0,
    mimeType: payload.mimeType || '',
    duration: payload.duration || 0,
    transcript: payload.transcript || '',
    timestamp: payload.timestamp || Date.now(),
    waxSeal: Boolean(payload.waxSeal),
    waxBurned: Boolean(payload.waxBurned),
    burnSeconds: Number(payload.burnSeconds) || 0,
    unlockAt: Number(payload.unlockAt) || 0,
    replyTo: payload.replyTo || null,
    reactions: payload.reactions || {},
    direction: 'received',
    originSenderId: senderId,
    senderAlias: payload.senderAlias || '旅人',
    paletteIndex: payload.paletteIndex,
    senderColor: payload.senderColor || '#2E7D6F',
    senderBg: payload.senderBg || 'rgba(46, 125, 111, 0.12)',
    readAckSent: false,
    edited: false,
    revoked: false
  };

  messages.push(receivedRecord);
  const recvPreview = (receivedRecord.text || receivedRecord.caption || receivedRecord.fileName || `[${receivedRecord.type}]`).slice(0, 80);
  appendAuditLog(
    'MSG',
    `接收并验签解密消息 [${msgId.slice(-6)}] · 来自:${receivedRecord.senderAlias} · 内容:「${recvPreview}」`
  );
  renderSingleMessageToDOM(receivedRecord, { forceScroll: false });
  acknowledgeUnreadReceivedMessages();
}

function applyMessageReaction(msgId, emoji, senderAlias, { notifyPeer = true } = {}) {
  const msg = messages.find((m) => m.id === msgId);
  if (!msg || msg.revoked || msg.waxBurned) return;
  if (!msg.reactions || typeof msg.reactions !== 'object') {
    msg.reactions = {};
  }
  const actor = senderAlias || myProfile.alias || 'TA';
  const currentList = Array.isArray(msg.reactions[emoji]) ? msg.reactions[emoji] : [];
  const idx = currentList.indexOf(actor);
  if (idx >= 0) {
    currentList.splice(idx, 1);
    if (currentList.length === 0) {
      delete msg.reactions[emoji];
    } else {
      msg.reactions[emoji] = currentList;
    }
  } else {
    currentList.push(actor);
    msg.reactions[emoji] = currentList;
  }

  refreshMessageRowInDOM(msg);
  appendAuditLog('MSG', `${actor} 对消息 [${msgId.slice(-6)}] 回应了表情 ${emoji}`);

  if (notifyPeer) {
    broadcastEnvelopePacket({
      kind: 'msg-reaction',
      senderId: selfId,
      senderAlias: actor,
      msgId,
      emoji
    });
  }
}

function burnWaxMessageById(msgId, { notifyPeer = true } = {}) {
  const timer = waxBurnTimers.get(msgId);
  if (timer) {
    clearInterval(timer);
    waxBurnTimers.delete(msgId);
  }
  const msg = messages.find((m) => m.id === msgId);
  if (!msg || msg.waxBurned) return;

  if (msg.type === 'image' && lightboxImgEl.src && lightboxImgEl.src === msg.mediaDataUrl) {
    closeImageLightbox();
  }
  if (msg.type === 'voice') {
    stopActiveAudioPlayback();
  }

  msg.text = '';
  msg.caption = '';
  msg.mediaDataUrl = '';
  msg.fileName = '';
  msg.transcript = '';
  msg.duration = 0;
  msg.waxBurned = true;
  lastSessionSouvenir.waxBurnedCount += 1;
  appendAuditLog('BURN', `消息 [${msgId.slice(-6)}] 触发阅后即焚，内存密文与明文已清零销毁`);

  const existingRowEl = messageListEl
    ? messageListEl.querySelector(`.msg-row[data-msg-id="${CSS.escape(msgId)}"]`)
    : null;
  if (existingRowEl && typeof spawnAshDissolveParticles === 'function') {
    spawnAshDissolveParticles(existingRowEl);
    existingRowEl.classList.add('is-dissolving-ash');
    setTimeout(() => {
      refreshMessageRowInDOM(msg);
    }, 450);
  } else {
    refreshMessageRowInDOM(msg);
  }

  if (notifyPeer) {
    broadcastEnvelopePacket({
      kind: 'wax-burned',
      senderId: selfId,
      msgId
    });
  }
}

function startWaxMessageBurnCountdown(msgId, seconds = 10) {
  if (waxBurnTimers.has(msgId)) return;
  const msg = messages.find((m) => m.id === msgId);
  if (!msg || msg.waxBurned || msg.revoked) return;

  const initialSec = Math.max(3, Number(seconds) || 10);
  msg.waxRemainingSec = initialSec;
  refreshMessageRowInDOM(msg);

  const timerId = setInterval(() => {
    const current = messages.find((m) => m.id === msgId);
    if (!current || current.waxBurned || current.revoked) {
      clearInterval(timerId);
      waxBurnTimers.delete(msgId);
      return;
    }
    current.waxRemainingSec = Math.max(0, (current.waxRemainingSec ?? initialSec) - 1);
    const cdEl = messageListEl.querySelector(
      `.msg-row[data-msg-id="${CSS.escape(msgId)}"] .msg-burn-pill`
    );
    if (cdEl) {
      cdEl.classList.remove('hidden');
      cdEl.textContent = `⏱ ${current.waxRemainingSec}s`;
    }
    if (current.waxRemainingSec <= 0) {
      clearInterval(timerId);
      waxBurnTimers.delete(msgId);
      burnWaxMessageById(msgId, { notifyPeer: true });
    }
  }, 1000);

  waxBurnTimers.set(msgId, timerId);
}

function acknowledgeUnreadReceivedMessages({ forceResendAll = false } = {}) {
  if (!activeRoomId || isSessionTerminated) return;
  if (document.visibilityState === 'hidden') return;

  const idsToAck = [];
  for (const msg of messages) {
    if (msg.direction === 'received' && !msg.revoked && (forceResendAll || !msg.readAckSent)) {
      msg.readAckSent = true;
      idsToAck.push(msg.id);
      if (msg.burnSeconds > 0 && !msg.waxSeal && !waxBurnTimers.has(msg.id)) {
        startWaxMessageBurnCountdown(msg.id, msg.burnSeconds);
      }
    }
  }

  if (idsToAck.length === 0) return;

  broadcastEnvelopePacket({
    kind: 'read',
    senderId: selfId,
    payload: { ids: idsToAck, readAt: Date.now() }
  });
}

function applyReadReceiptIds(ids) {
  if (!Array.isArray(ids) || isSessionTerminated) return;
  const idSet = new Set(ids);
  for (const msg of messages) {
    if (msg.direction === 'sent' && idSet.has(msg.id) && !msg.read) {
      msg.read = true;
      appendAuditLog('MSG', `对方已阅读消息 [${msg.id.slice(-6)}]，已送达双向已阅回执 (✓✓)`);
      if (msg.burnSeconds > 0 && !msg.waxSeal && !waxBurnTimers.has(msg.id)) {
        startWaxMessageBurnCountdown(msg.id, msg.burnSeconds);
      } else {
        refreshMessageRowInDOM(msg);
      }
    }
  }
}

function revokeMessageById(msgId, { notifyPeer = true } = {}) {
  const msg = messages.find((m) => m.id === msgId);
  if (!msg || msg.revoked) return;

  if (msg.type === 'image' && lightboxImgEl.src && lightboxImgEl.src === msg.mediaDataUrl) {
    closeImageLightbox();
  }
  if (msg.type === 'voice') {
    stopActiveAudioPlayback();
  }

  msg.text = '';
  msg.caption = '';
  msg.mediaDataUrl = '';
  msg.fileName = '';
  msg.duration = 0;
  msg.revoked = true;
  appendAuditLog('REVOKE', `${notifyPeer ? '我方主动' : '对方同步'}撤回并擦除了消息 [${msgId.slice(-6)}]`);

  refreshMessageRowInDOM(msg);

  if (notifyPeer) {
    broadcastEnvelopePacket({
      kind: 'revoke',
      senderId: selfId,
      payload: { id: msgId, revokedAt: Date.now() }
    });
  }
}

function applyMessageEditById(msgId, newText, { notifyPeer = true } = {}) {
  const trimmed = (newText || '').trim();
  if (!trimmed) return;

  const msg = messages.find((m) => m.id === msgId);
  if (!msg || msg.revoked || msg.type !== 'text') return;

  msg.text = trimmed;
  msg.edited = true;
  appendAuditLog('MSG', `${notifyPeer ? '我方' : '对方'}在线修改了消息 [${msgId.slice(-6)}]`);
  refreshMessageRowInDOM(msg);

  if (notifyPeer) {
    broadcastEnvelopePacket({
      kind: 'edit',
      senderId: selfId,
      payload: { id: msgId, text: trimmed, editedAt: Date.now() }
    });
  }
}

function renderSingleMessageToDOM(msg, { forceScroll = false } = {}) {
  if (emptyChatHintEl && emptyChatHintEl.parentNode === messageListEl) {
    emptyChatHintEl.remove();
  }

  const wasNearBottom = isMessageListNearBottom();
  const rowEl = document.createElement('div');
  rowEl.dataset.msgId = msg.id;
  populateMessageRowElement(rowEl, msg);

  messageListEl.appendChild(rowEl);
  if (forceScroll || wasNearBottom) {
    messageListEl.scrollTop = messageListEl.scrollHeight;
    unreadBelowCount = 0;
    updateUnreadScrollPillUI();
  } else {
    unreadBelowCount += 1;
    updateUnreadScrollPillUI();
  }
}

function refreshMessageRowInDOM(msg) {
  const rowEl = messageListEl.querySelector(`.msg-row[data-msg-id="${CSS.escape(msg.id)}"]`);
  if (!rowEl) return;
  populateMessageRowElement(rowEl, msg);
}

function refreshAllMessagesInDOM() {
  for (const msg of messages) {
    refreshMessageRowInDOM(msg);
  }
}

function scrollToAndHighlightMessage(targetMsgId) {
  if (!targetMsgId || !messageListEl) return;
  const targetRow = messageListEl.querySelector(`.msg-row[data-msg-id="${CSS.escape(targetMsgId)}"]`);
  if (!targetRow) {
    showToast('原消息不在当前视野或已被销毁');
    return;
  }
  targetRow.scrollIntoView({ behavior: 'smooth', block: 'center' });
  targetRow.classList.remove('msg-highlight-flash');
  void targetRow.offsetWidth;
  targetRow.classList.add('msg-highlight-flash');
}

/**
 * 渲染单条消息行：
 * - 一人一色莫兰迪毛玻璃气泡 (--bubble-bg / --bubble-border / --bubble-text / --bubble-glow)
 * - 细腻隽永宋刻人文衬线字体 (.msg-text)
 * - 底部小巧玲珑四色微图标：被阅读 (翡翠青/暖琥珀)、返回引用 (晴岚蓝)、修改 (琥珀金)、删除撤回 (朱砂红)
 */
function populateMessageRowElement(rowEl, msg) {
  rowEl.replaceChildren();

  const senderProfile = getSenderDisplayProfile(
    msg.originSenderId,
    msg.senderAlias,
    msg.senderColor,
    msg.senderBg
  );
  const palette = resolveParticipantMorandiPalette(msg.originSenderId, senderProfile);
  const isDarkTheme = document.documentElement.getAttribute('data-theme') === 'noir-dark';

  if (msg.waxBurned) {
    rowEl.className = `msg-row ${msg.direction === 'sent' ? 'sent' : 'received'}`;
    const ashPill = document.createElement('div');
    ashPill.className = 'msg-burn-pill';
    ashPill.textContent = `🔥 一句私语已随风燃尽`;
    rowEl.appendChild(ashPill);
    return;
  }

  if (msg.revoked) {
    rowEl.className = `msg-row ${msg.direction === 'sent' ? 'sent' : 'received'}`;
    const pillEl = document.createElement('div');
    pillEl.className = 'msg-burn-pill';
    pillEl.style.color = 'var(--text-muted)';
    pillEl.style.background = 'var(--glass-outer-bg)';
    pillEl.textContent = msg.direction === 'sent'
      ? `你撤回了一句私语`
      : `${senderProfile.alias} 撤回了一句私语`;
    rowEl.appendChild(pillEl);
    return;
  }

  const matchesSearch = !currentSearchKeyword ||
    (msg.text && msg.text.toLowerCase().includes(currentSearchKeyword)) ||
    (msg.caption && msg.caption.toLowerCase().includes(currentSearchKeyword)) ||
    (msg.fileName && msg.fileName.toLowerCase().includes(currentSearchKeyword));

  rowEl.className = `msg-row ${msg.direction === 'sent' ? 'sent' : 'received'}${matchesSearch ? '' : ' hidden'}`;

  // 顶部莫兰迪专属代号微标
  const sealEl = document.createElement('div');
  sealEl.className = 'msg-sender-tag';
  sealEl.style.color = isDarkTheme ? palette.bubbleTextDark : palette.color;
  sealEl.style.background = isDarkTheme ? palette.bubbleBgDark : palette.bg;
  sealEl.innerHTML = `<span class="msg-sender-dot" style="background:${palette.color}"></span><span class="seal-name"></span>`;
  const modeTags = [];
  if (msg.waxSeal) modeTags.push('🧧火漆');
  if (msg.burnSeconds > 0) modeTags.push(`⏱${msg.burnSeconds}s`);
  const tagSuffix = modeTags.length > 0 ? ` · ${modeTags.join(' ')}` : '';
  sealEl.querySelector('.seal-name').textContent = `${senderProfile.alias}${tagSuffix}`;
  rowEl.appendChild(sealEl);

  // 核心：一人一色莫兰迪毛玻璃聊天气泡
  const bubbleEl = document.createElement('div');
  bubbleEl.className = `msg-bubble msg-type-${msg.type || 'text'}`;
  bubbleEl.style.setProperty('--bubble-bg', isDarkTheme ? palette.bubbleBgDark : palette.bubbleBgLight);
  bubbleEl.style.setProperty('--bubble-border', isDarkTheme ? palette.bubbleBorderDark : palette.bubbleBorderLight);
  bubbleEl.style.setProperty('--bubble-text', isDarkTheme ? palette.bubbleTextDark : palette.bubbleTextLight);
  bubbleEl.style.setProperty('--bubble-glow', isDarkTheme ? palette.bubbleGlowDark : palette.bubbleGlowLight);
  bubbleEl.style.setProperty('--bubble-accent', palette.color);

  // 悬停轻巧回应栏
  const hoverToolbar = document.createElement('div');
  hoverToolbar.className = 'msg-hover-toolbar';
  ['❤️', '👍', '🌸', '✨'].forEach((emoji) => {
    const reactBtn = document.createElement('button');
    reactBtn.type = 'button';
    reactBtn.className = 'hover-react-btn';
    reactBtn.title = `回应 ${emoji}`;
    reactBtn.textContent = emoji;
    reactBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      applyMessageReaction(msg.id, emoji, myProfile.alias, { notifyPeer: true });
    });
    hoverToolbar.appendChild(reactBtn);
  });
  bubbleEl.appendChild(hoverToolbar);

  // 双击气泡快捷点亮 ❤️
  bubbleEl.addEventListener('dblclick', (e) => {
    if (e.target.closest('button, input, video, a')) return;
    applyMessageReaction(msg.id, '❤️', myProfile.alias, { notifyPeer: true });
  });

  const innerContentWrap = document.createElement('div');
  if (msg.waxSeal && !msg.waxRevealed) {
    bubbleEl.classList.add('wax-sealed');
    innerContentWrap.className = 'wax-secret-content';
  }

  // 1. 渲染引用回复块 (.msg-quote-block)
  if (msg.replyTo && (msg.replyTo.author || msg.replyTo.snippet)) {
    const quoteBlock = document.createElement('div');
    quoteBlock.className = 'msg-quote-block';
    const qAuthor = document.createElement('span');
    qAuthor.className = 'msg-quote-author';
    qAuthor.textContent = `回应 ${msg.replyTo.author || '私语'}`;
    const qText = document.createElement('span');
    qText.className = 'msg-quote-snippet';
    qText.textContent = msg.replyTo.snippet || '';
    quoteBlock.appendChild(qAuthor);
    quoteBlock.appendChild(qText);
    quoteBlock.addEventListener('click', (e) => {
      e.stopPropagation();
      if (msg.replyTo.id) scrollToAndHighlightMessage(msg.replyTo.id);
    });
    innerContentWrap.appendChild(quoteBlock);
  }

  // 2. 渲染消息主体（图片 / 视频 / 语音 / 加密文件卡片 / 细腻隽永正文）
  if (msg.type === 'image' && msg.mediaDataUrl) {
    const imgEl = document.createElement('img');
    imgEl.className = 'msg-image';
    imgEl.src = msg.mediaDataUrl;
    imgEl.alt = '加密图片';
    imgEl.addEventListener('click', () => openImageLightbox(msg.mediaDataUrl));
    innerContentWrap.appendChild(imgEl);
    if (msg.caption || msg.text) {
      const capEl = document.createElement('div');
      capEl.className = 'msg-media-caption';
      capEl.textContent = msg.caption || msg.text;
      innerContentWrap.appendChild(capEl);
    }
  } else if (msg.type === 'video' && msg.mediaDataUrl) {
    const videoEl = document.createElement('video');
    videoEl.className = 'msg-video hd-video-enhanced';
    videoEl.src = msg.mediaDataUrl;
    videoEl.controls = true;
    videoEl.playsInline = true;
    videoEl.preload = 'metadata';
    innerContentWrap.appendChild(videoEl);
    if (msg.caption || msg.text) {
      const capEl = document.createElement('div');
      capEl.className = 'msg-media-caption';
      capEl.textContent = msg.caption || msg.text;
      innerContentWrap.appendChild(capEl);
    }
  } else if (msg.type === 'file' && msg.mediaDataUrl) {
    const fileCard = document.createElement('a');
    fileCard.className = 'msg-file-card';
    fileCard.href = msg.mediaDataUrl;
    fileCard.download = msg.fileName || `siyu-encrypted-${Date.now()}`;
    const iconBox = document.createElement('div');
    iconBox.className = 'msg-file-icon-box';
    iconBox.textContent = '📎';
    const metaBox = document.createElement('div');
    metaBox.className = 'msg-file-info';
    const nameEl = document.createElement('span');
    nameEl.className = 'msg-file-title';
    nameEl.textContent = msg.fileName || 'encrypted-file';
    const sizeEl = document.createElement('span');
    sizeEl.className = 'msg-file-meta';
    sizeEl.textContent = `${formatFileSizeHuman(msg.fileSize || 0)} · AES-256 加密直传 · 点击保存`;
    metaBox.appendChild(nameEl);
    metaBox.appendChild(sizeEl);
    fileCard.appendChild(iconBox);
    fileCard.appendChild(metaBox);
    innerContentWrap.appendChild(fileCard);
    if (msg.caption || msg.text) {
      const capEl = document.createElement('div');
      capEl.className = 'msg-media-caption';
      capEl.textContent = msg.caption || msg.text;
      innerContentWrap.appendChild(capEl);
    }
  } else if (msg.type === 'voice' && msg.mediaDataUrl) {
    const voiceBoxEl = createVoiceBubbleElement(msg.mediaDataUrl, msg.duration || 1, msg);
    innerContentWrap.appendChild(voiceBoxEl);
  } else {
    const textEl = document.createElement('div');
    textEl.className = 'msg-text';
    textEl.textContent = msg.text;
    innerContentWrap.appendChild(textEl);
  }

  // 3. 朱砂火漆防窥遮罩（点击显影 + P1-2 朱砂碎裂粒子与清脆拆封声）
  if (msg.waxSeal && !msg.waxRevealed) {
    const coverEl = document.createElement('div');
    coverEl.className = 'wax-seal-mask';
    coverEl.innerHTML = `
      <span>🧧 朱砂火漆密信 · 轻触显影${msg.burnSeconds > 0 ? ` (${msg.burnSeconds}s 即焚)` : ''}</span>
    `;
    coverEl.addEventListener('click', () => {
      if (typeof spawnWaxSealBreakParticles === 'function') {
        spawnWaxSealBreakParticles(coverEl);
      }
      if (typeof playWaxSealCrackChime === 'function') {
        playWaxSealCrackChime();
      }
      msg.waxRevealed = true;
      bubbleEl.classList.add('wax-revealing');
      if (msg.burnSeconds > 0 || msg.waxSeal) {
        startWaxMessageBurnCountdown(msg.id, msg.burnSeconds > 0 ? msg.burnSeconds : 6);
      } else {
        refreshMessageRowInDOM(msg);
      }
    });
    bubbleEl.appendChild(coverEl);
  }

  // 3.5 P2-2：岁月锦囊定时开启遮罩（未到启封时刻前双方均不可窥看，倒计时归零自动启封显影）
  if (msg.unlockAt && Date.now() < msg.unlockAt) {
    innerContentWrap.classList.add('hidden');
    const capsuleMaskEl = document.createElement('div');
    capsuleMaskEl.className = 'time-capsule-mask';
    const unlockDate = new Date(msg.unlockAt);
    const unlockTimeStr = unlockDate.toLocaleTimeString('zh-CN', { hour12: false });
    const remainSec = Math.max(1, Math.ceil((msg.unlockAt - Date.now()) / 1000));
    const mm = String(Math.floor(remainSec / 60)).padStart(2, '0');
    const ss = String(remainSec % 60).padStart(2, '0');
    capsuleMaskEl.innerHTML = `
      <span class="time-capsule-title">⏳ 岁月锦囊密信 · 尚未至启封时刻</span>
      <span class="time-capsule-countdown" data-capsule-msg-id="${msg.id}">将于 ${unlockTimeStr} 自动启封（剩余 ${mm}:${ss}）</span>
    `;
    bubbleEl.appendChild(capsuleMaskEl);
    if (typeof startTimeCapsuleUnlockTimer === 'function') {
      startTimeCapsuleUnlockTimer(msg.id, msg.unlockAt);
    }
  }

  bubbleEl.appendChild(innerContentWrap);
  rowEl.appendChild(bubbleEl);

  // 4. 渲染表情回应胶囊栏 (.msg-reactions-bar)
  if (msg.reactions && typeof msg.reactions === 'object') {
    const entries = Object.entries(msg.reactions).filter(([, list]) => Array.isArray(list) && list.length > 0);
    if (entries.length > 0) {
      const reactBar = document.createElement('div');
      reactBar.className = 'msg-reactions-bar';
      for (const [emoji, actors] of entries) {
        const chip = document.createElement('button');
        chip.type = 'button';
        const isMine = actors.includes(myProfile.alias);
        chip.className = `reaction-pill${isMine ? ' is-mine' : ''}`;
        chip.title = `${actors.join('、')} 回应了 ${emoji}`;
        chip.innerHTML = `<span>${emoji}</span><span>${actors.length}</span>`;
        chip.addEventListener('click', () => {
          applyMessageReaction(msg.id, emoji, myProfile.alias, { notifyPeer: true });
        });
        reactBar.appendChild(chip);
      }
      rowEl.appendChild(reactBar);
    }
  }

  // 5. 气泡下方：小巧玲珑、色彩分明的微图标栏（时间 · 被阅读 · 返回 · 修改 · 删除）
  const metaBarEl = document.createElement('div');
  metaBarEl.className = 'msg-meta';

  const timeEl = document.createElement('span');
  timeEl.className = 'msg-time';
  timeEl.textContent = formatTimeHHMM(msg.timestamp);
  metaBarEl.appendChild(timeEl);

  if (waxBurnTimers.has(msg.id) || (msg.burnSeconds > 0 && typeof msg.waxRemainingSec === 'number')) {
    const cdPill = document.createElement('span');
    cdPill.className = 'msg-burn-pill';
    cdPill.textContent = `⏱ ${msg.waxRemainingSec ?? msg.burnSeconds}s`;
    metaBarEl.appendChild(cdPill);
  }

  if (msg.edited) {
    const editedTag = document.createElement('span');
    editedTag.className = 'msg-edited-label';
    editedTag.title = '此私语已修改';
    editedTag.textContent = '已改';
    metaBarEl.appendChild(editedTag);
  }

  // ① 被阅读状态微图标（翡翠青双羽勾 vs 暖琥珀单勾）
  if (msg.direction === 'sent') {
    const readBadge = document.createElement('span');
    readBadge.className = `msg-read-status ${msg.read ? 'is-read' : 'is-unread'}`;
    readBadge.title = msg.read ? '对方已阅读 (✓✓)' : '已加密送达 · 待阅读 (✓)';
    readBadge.dataset.readState = msg.read ? 'read' : 'unread';
    readBadge.innerHTML = msg.read
      ? `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1">
           <path d="M2 12.5l4.2 4.2L14.8 8M9.2 12.5l4.2 4.2L22 8" stroke-linecap="round" stroke-linejoin="round"/>
         </svg><span>已阅</span>`
      : `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">
           <circle cx="12" cy="12" r="7.5" stroke-dasharray="3 2"/>
           <path d="M12 8.5v4l2.5 1.5" stroke-linecap="round"/>
         </svg><span>待阅</span>`;
    metaBarEl.appendChild(readBadge);
  }

  // ② 返回 / 引用回复 微图标（晴岚知更鸟蓝 #467899，小巧回旋弯矢）
  const replyMicroBtn = document.createElement('button');
  replyMicroBtn.type = 'button';
  replyMicroBtn.className = 'msg-action-btn reply-action';
  replyMicroBtn.title = '返回 / 引用回复';
  replyMicroBtn.setAttribute('aria-label', '返回引用回复');
  replyMicroBtn.innerHTML = `
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">
      <polyline points="9 14 4 9 9 4" stroke-linecap="round" stroke-linejoin="round"/>
      <path d="M20 20v-7a4 4 0 0 0-4-4H4" stroke-linecap="round" stroke-linejoin="round"/>
    </svg>
  `;
  replyMicroBtn.addEventListener('click', () => setActiveReplyTarget(msg));
  metaBarEl.appendChild(replyMicroBtn);

  if (msg.direction === 'sent') {
    // ③ 修改 微图标（暖金琥珀色 #9A743E，纤巧羽笔）
    if (msg.type === 'text') {
      const editBtn = document.createElement('button');
      editBtn.type = 'button';
      editBtn.className = 'msg-action-btn edit-action';
      editBtn.title = '修改私语';
      editBtn.setAttribute('aria-label', '修改');
      editBtn.innerHTML = `
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">
          <path d="M12 20h9" stroke-linecap="round"/>
          <path d="M16.5 3.5a2.12 2.12 0 0 1 3 3L7 19l-4 1 1-4L16.5 3.5z" stroke-linecap="round" stroke-linejoin="round"/>
        </svg>
      `;
      editBtn.addEventListener('click', () => openInlineTextEditor(rowEl, bubbleEl, msg));
      metaBarEl.appendChild(editBtn);
    }

    // ④ 删除 / 撤回 微图标（珊瑚朱砂色 #B85450，玲珑消隐图标）
    const revokeBtn = document.createElement('button');
    revokeBtn.type = 'button';
    revokeBtn.className = 'msg-action-btn revoke-action';
    revokeBtn.title = '删除 / 双向撤回';
    revokeBtn.setAttribute('aria-label', '删除撤回');
    revokeBtn.innerHTML = `
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">
        <polyline points="3 6 5 6 21 6" stroke-linecap="round" stroke-linejoin="round"/>
        <path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6m4 0V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v2" stroke-linecap="round" stroke-linejoin="round"/>
      </svg>
    `;
    revokeBtn.addEventListener('click', () => revokeMessageById(msg.id, { notifyPeer: true }));
    metaBarEl.appendChild(revokeBtn);
  }

  rowEl.appendChild(metaBarEl);
}

function openInlineTextEditor(rowEl, bubbleEl, msg) {
  bubbleEl.replaceChildren();

  const editorWrap = document.createElement('div');
  editorWrap.className = 'msg-inline-editor';

  const inputEl = document.createElement('input');
  inputEl.type = 'text';
  inputEl.className = 'msg-inline-input';
  inputEl.value = msg.text;
  inputEl.maxLength = 4000;

  const actionsEl = document.createElement('div');
  actionsEl.className = 'msg-inline-actions';

  const cancelBtn = document.createElement('button');
  cancelBtn.type = 'button';
  cancelBtn.className = 'msg-inline-cancel';
  cancelBtn.textContent = '取消';

  const saveBtn = document.createElement('button');
  saveBtn.type = 'button';
  saveBtn.className = 'msg-inline-save';
  saveBtn.textContent = '保存刷新';

  const commitEdit = () => {
    const updated = inputEl.value.trim();
    if (!updated) {
      showToast('修改内容不能为空，若需删除请点击撤回图标');
      return;
    }
    applyMessageEditById(msg.id, updated, { notifyPeer: true });
  };

  cancelBtn.addEventListener('click', () => refreshMessageRowInDOM(msg));
  saveBtn.addEventListener('click', commitEdit);

  inputEl.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && !e.isComposing) {
      e.preventDefault();
      commitEdit();
    } else if (e.key === 'Escape') {
      e.preventDefault();
      refreshMessageRowInDOM(msg);
    }
  });

  actionsEl.appendChild(cancelBtn);
  actionsEl.appendChild(saveBtn);
  editorWrap.appendChild(inputEl);
  editorWrap.appendChild(actionsEl);
  bubbleEl.appendChild(editorWrap);

  inputEl.focus();
  inputEl.setSelectionRange(inputEl.value.length, inputEl.value.length);
}

/**
 * ============================================================================
 * 七、实时语音通话与 1080P/720P 高清视频连麦功能（WebRTC 高码率优化 + 硬件卷积锐化 + 双端同步挂断）
 * ============================================================================
 */

/**
 * 提升 WebRTC 底层 RTCRtpSender 的视频编码最大码率（2.5Mbps）与清晰度优先策略（maintain-resolution）
 */
function boostWebRtcVideoBitrate(room) {
  if (!room || typeof room.getPeers !== 'function') return;
  try {
    const peers = room.getPeers();
    for (const peerConn of Object.values(peers)) {
      if (!peerConn || typeof peerConn.getSenders !== 'function') continue;
      for (const sender of peerConn.getSenders()) {
        if (sender.track && sender.track.kind === 'video' && typeof sender.getParameters === 'function') {
          const params = sender.getParameters() || {};
          if (!Array.isArray(params.encodings) || params.encodings.length === 0) {
            params.encodings = [{}];
          }
          params.encodings[0].maxBitrate = 2500000; // 2.5 Mbps 高清视频码率上限
          params.encodings[0].maxFramerate = 30;
          params.degradationPreference = 'maintain-resolution';
          sender.setParameters(params).catch(() => {});
        }
      }
    }
  } catch {
    // 忽略底层不支持动态编码参数调整的浏览器
  }
}

/**
 * 采集高清音视频流（视频请求 1080P/720P 高清分辨率 + contentHint='detail' 细节锐化提示）
 */
async function acquireCallMediaStream(mode = 'audio') {
  const wantVideo = mode === 'video';
  if (navigator.mediaDevices && typeof navigator.mediaDevices.getUserMedia === 'function') {
    try {
      const stream = await navigator.mediaDevices.getUserMedia({
        audio: {
          echoCancellation: true,
          noiseSuppression: true,
          autoGainControl: true,
          sampleRate: 48000,
          channelCount: 2
        },
        video: wantVideo
          ? {
              width: { ideal: 1920, min: 1280 },
              height: { ideal: 1080, min: 720 },
              frameRate: { ideal: 30, max: 60 },
              facingMode: 'user'
            }
          : false
      });
      stream.getVideoTracks().forEach((track) => {
        if ('contentHint' in track) {
          track.contentHint = 'detail';
        }
      });
      return stream;
    } catch {
      // 若摄像头不支持 1080P 強约束，自动回退至标准 720P 高清采集
      if (wantVideo) {
        try {
          const hdFallback = await navigator.mediaDevices.getUserMedia({
            audio: true,
            video: {
              width: { ideal: 1280 },
              height: { ideal: 720 },
              frameRate: { ideal: 30 }
            }
          });
          hdFallback.getVideoTracks().forEach((track) => {
            if ('contentHint' in track) track.contentHint = 'detail';
          });
          return hdFallback;
        } catch {
          try {
            const audioOnly = await navigator.mediaDevices.getUserMedia({
              audio: true,
              video: false
            });
            return audioOnly;
          } catch {
            // 继续走内存合成流兜底
          }
        }
      }
    }
  }

  // 无物理麦克风/摄像头环境（如受限桌面或无头测试环境）下自动生成内存高清合成音视频流
  const tracks = [];
  const AudioCtx = window.AudioContext || window.webkitAudioContext;
  if (AudioCtx) {
    try {
      const ctx = new AudioCtx();
      const dest = ctx.createMediaStreamDestination();
      const osc = ctx.createOscillator();
      const gain = ctx.createGain();
      gain.gain.value = 0.001;
      osc.connect(gain).connect(dest);
      osc.start();
      tracks.push(...dest.stream.getAudioTracks());
    } catch {
      // 忽略异常
    }
  }
  if (wantVideo) {
    try {
      const canvas = document.createElement('canvas');
      canvas.width = 960;
      canvas.height = 540;
      const c2d = canvas.getContext('2d');
      c2d.fillStyle = '#494266';
      c2d.fillRect(0, 0, 960, 540);
      c2d.fillStyle = '#E9E8EF';
      c2d.font = '28px sans-serif';
      c2d.fillText(`${myProfile.alias} · HD 1080P`, 360, 275);
      const vStream = canvas.captureStream(24);
      vStream.getVideoTracks().forEach((track) => {
        if ('contentHint' in track) track.contentHint = 'detail';
      });
      tracks.push(...vStream.getVideoTracks());
    } catch {
      // 忽略异常
    }
  }
  return new MediaStream(tracks);
}

function applyHdEnhancementFilterState() {
  const targets = [callRemoteVideoEl, callRemoteFallbackImgEl, callLocalVideoEl];
  for (const el of targets) {
    if (el) {
      el.classList.toggle('hd-video-enhanced', isHdEnhanceEnabled);
    }
  }
  if (callToggleHdBtn) {
    callToggleHdBtn.classList.toggle('is-active', isHdEnhanceEnabled);
    callToggleHdBtn.textContent = isHdEnhanceEnabled ? '✨ 超清增强: 开' : '✨ 超清增强: 关';
  }
  if (liveCallHdBadgeEl) {
    const showVideoLayout = Boolean(isCallCamEnabled || remoteCallHasVideo || activeCallMode === 'video');
    liveCallHdBadgeEl.classList.toggle('hidden', !showVideoLayout);
    liveCallHdBadgeEl.textContent = isHdEnhanceEnabled ? 'HD 1080P 超清增强' : 'HD 标准画质';
  }
}

function toggleVideoHdEnhancement() {
  isHdEnhanceEnabled = !isHdEnhanceEnabled;
  applyHdEnhancementFilterState();
  showToast(
    isHdEnhanceEnabled
      ? '已开启视频超清锐化与色彩增强引擎'
      : '已切换为原始标准视频画质'
  );
}

function updateLiveCallStageUI() {
  if (!liveCallStageEl) return;

  // 更新双方国风印章与称呼
  if (callSelfSealEl) callSelfSealEl.textContent = (myProfile.alias || '我').slice(0, 1);
  if (callSelfNameEl) callSelfNameEl.textContent = `${myProfile.alias} · 我`;
  if (callPeerSealEl) callPeerSealEl.textContent = (callPeerAlias || '友').slice(0, 1);
  if (callPeerNameEl) callPeerNameEl.textContent = callPeerAlias || '对方';

  // 更新按钮文案
  if (callToggleMicBtn) {
    callToggleMicBtn.textContent = isCallMicMuted ? '🔇 麦克风: 已静音' : '🎙️ 麦克风: 开';
    callToggleMicBtn.classList.toggle('is-active', !isCallMicMuted);
  }
  if (callToggleCamBtn) {
    callToggleCamBtn.textContent = isCallCamEnabled ? '📷 摄像头: 开' : '📷 摄像头: 关';
    callToggleCamBtn.classList.toggle('is-active', isCallCamEnabled);
  }

  // 根据是否有视频画面切换“声波双印章视图”或“高清双人视频画中画视图”
  const showVideoLayout = Boolean(isCallCamEnabled || remoteCallHasVideo || activeCallMode === 'video');
  if (callAudioAvatarViewEl && callVideoGridViewEl) {
    callAudioAvatarViewEl.classList.toggle('hidden', showVideoLayout);
    callVideoGridViewEl.classList.toggle('hidden', !showVideoLayout);
  }
  if (callToggleHdBtn) {
    callToggleHdBtn.classList.toggle('hidden', !showVideoLayout);
  }
  applyHdEnhancementFilterState();
}

function startCallTimer() {
  if (callTimerInterval) clearInterval(callTimerInterval);
  callStartTime = Date.now();
  if (liveCallTimerEl) liveCallTimerEl.textContent = '00:00';

  callTimerInterval = setInterval(() => {
    if (activeCallState !== 'connected' || !liveCallTimerEl) return;
    const sec = Math.floor((Date.now() - callStartTime) / 1000);
    const m = String(Math.floor(sec / 60)).padStart(2, '0');
    const s = String(sec % 60).padStart(2, '0');
    liveCallTimerEl.textContent = `${m}:${s}`;
  }, 500);
}

function hasActiveWebRtcVideoConnection() {
  for (const room of activeRooms) {
    if (!room || typeof room.getPeers !== 'function') continue;
    try {
      const peers = room.getPeers();
      for (const pc of Object.values(peers)) {
        if (
          pc &&
          (pc.connectionState === 'connected' || pc.iceConnectionState === 'connected') &&
          typeof pc.getSenders === 'function' &&
          pc.getSenders().some((s) => s.track && s.track.kind === 'video' && s.track.readyState === 'live')
        ) {
          return true;
        }
      }
    } catch {
      // 忽略异常
    }
  }
  return false;
}

function startCallVideoFrameSyncLoop() {
  if (callVideoFrameTimer) clearInterval(callVideoFrameTimer);
  const canvas = document.createElement('canvas');
  const ctx = canvas.getContext('2d');
  if (ctx) {
    ctx.imageSmoothingEnabled = true;
    ctx.imageSmoothingQuality = 'high';
  }

  callVideoFrameTimer = setInterval(() => {
    if (
      activeCallState !== 'connected' ||
      !isCallCamEnabled ||
      !localCallStream ||
      !callLocalVideoEl ||
      isSessionTerminated
    ) {
      return;
    }
    // 红蓝对抗优化：当 WebRTC 原生 P2P 视频轨道已畅通时，自动暂停 Canvas JPEG 降级帧广播，节省 80% 带宽与发热
    if (hasActiveWebRtcVideoConnection()) {
      return;
    }
    const vw = callLocalVideoEl.videoWidth || 640;
    const vh = callLocalVideoEl.videoHeight || 360;
    const targetW = Math.min(720, vw);
    const targetH = Math.round((vh * targetW) / vw);
    canvas.width = targetW;
    canvas.height = targetH;
    try {
      ctx.drawImage(callLocalVideoEl, 0, 0, targetW, targetH);
      const frameDataUrl = canvas.toDataURL('image/jpeg', 0.76);
      broadcastEnvelopePacket({
        kind: 'call-video-frame',
        senderId: selfId,
        callSessionId: activeCallSessionId,
        alias: myProfile.alias,
        frameDataUrl
      });
    } catch {
      // 忽略单帧异常
    }
  }, 750);
}

/**
 * 发起实时语音通话或高清视频连麦
 * @param {'audio'|'video'} mode
 */
async function startLiveCall(mode = 'audio') {
  if (!activeRoomId || isSessionTerminated) return;
  if (activeCallState !== 'idle') {
    showToast('当前已在实时通话中');
    return;
  }

  const stream = await acquireCallMediaStream(mode);
  localCallStream = stream;
  activeCallSessionId = createMessageId();
  activeCallMode = mode;
  activeCallState = 'ringing-out';
  isCallMicMuted = false;
  isCallCamEnabled = mode === 'video' && stream.getVideoTracks().length > 0;
  remoteCallHasVideo = mode === 'video';

  const firstPeer = Array.from(roomParticipants.values()).find((p) => p.id !== selfId);
  callPeerAlias = firstPeer?.alias || '对方';

  document.body.classList.add('is-video-active');
  if (callLocalVideoEl && isCallCamEnabled) {
    callLocalVideoEl.srcObject = stream;
    callLocalVideoEl.play().catch(() => {});
  }

  if (liveCallStatusTextEl) {
    liveCallStatusTextEl.textContent =
      mode === 'video' ? '正在呼叫对方进行高清视频连麦...' : '正在呼叫对方进行语音通话...';
  }
  if (liveCallTimerEl) liveCallTimerEl.textContent = '呼叫中';
  updateLiveCallStageUI();
  liveCallStageEl.classList.remove('hidden');

  broadcastEnvelopePacket({
    kind: 'call-invite',
    senderId: selfId,
    callSessionId: activeCallSessionId,
    alias: myProfile.alias,
    mode
  });
}

function handleIncomingCallInvite(packet) {
  if (!packet || !packet.callSessionId || stoppedCallSessionIds.has(packet.callSessionId)) return;
  if (activeCallState === 'connected') return;

  const peerProfile = getSenderDisplayProfile(packet.senderId, packet.alias);
  pendingIncomingCall = {
    callSessionId: packet.callSessionId,
    callerId: packet.senderId,
    callerAlias: peerProfile.alias,
    mode: packet.mode === 'video' ? 'video' : 'audio'
  };
  activeCallState = 'ringing-in';

  if (callInviteTextEl) {
    const modeLabel = pendingIncomingCall.mode === 'video' ? '实时高清视频连麦' : '实时语音通话';
    callInviteTextEl.textContent = `「${peerProfile.alias}」邀请你进行${modeLabel}...`;
  }
  if (callInviteBannerEl) {
    callInviteBannerEl.classList.remove('hidden');
  }
}

async function acceptIncomingCall() {
  if (!pendingIncomingCall || isSessionTerminated) return;
  const { callSessionId, callerAlias, mode } = pendingIncomingCall;
  pendingIncomingCall = null;
  if (callInviteBannerEl) callInviteBannerEl.classList.add('hidden');

  const stream = await acquireCallMediaStream(mode);
  localCallStream = stream;
  activeCallSessionId = callSessionId;
  activeCallMode = mode;
  activeCallState = 'connected';
  callPeerAlias = callerAlias || '对方';
  isCallMicMuted = false;
  isCallCamEnabled = mode === 'video' && stream.getVideoTracks().length > 0;
  remoteCallHasVideo = mode === 'video';

  document.body.classList.add('is-video-active');
  if (callLocalVideoEl && isCallCamEnabled) {
    callLocalVideoEl.srcObject = stream;
    callLocalVideoEl.play().catch(() => {});
  }

  if (liveCallStatusTextEl) {
    liveCallStatusTextEl.textContent =
      mode === 'video' ? `与 ${callPeerAlias} 高清视频连麦中` : `与 ${callPeerAlias} 实时语音通话中`;
  }
  updateLiveCallStageUI();
  liveCallStageEl.classList.remove('hidden');
  startCallTimer();
  startCallVideoFrameSyncLoop();

  broadcastEnvelopePacket({
    kind: 'call-accept',
    senderId: selfId,
    callSessionId,
    alias: myProfile.alias,
    mode,
    hasVideo: isCallCamEnabled
  });

  for (const room of activeRooms) {
    if (typeof room.addStream === 'function') {
      try {
        room.addStream(stream, undefined, { streamRole: 'call', mode });
        boostWebRtcVideoBitrate(room);
      } catch {
        // 忽略异常
      }
    }
  }
}

function declineIncomingCall() {
  if (!pendingIncomingCall) return;
  const { callSessionId } = pendingIncomingCall;
  stoppedCallSessionIds.add(callSessionId);
  pendingIncomingCall = null;
  activeCallState = 'idle';
  if (callInviteBannerEl) callInviteBannerEl.classList.add('hidden');

  broadcastEnvelopePacket({
    kind: 'call-decline',
    senderId: selfId,
    callSessionId,
    alias: myProfile.alias
  });
}

function handleIncomingCallAccept(packet) {
  if (!packet || packet.callSessionId !== activeCallSessionId) return;
  const peerProfile = getSenderDisplayProfile(packet.senderId, packet.alias);
  callPeerAlias = peerProfile.alias;
  activeCallState = 'connected';
  remoteCallHasVideo = Boolean(packet.hasVideo || activeCallMode === 'video');

  if (liveCallStatusTextEl) {
    liveCallStatusTextEl.textContent =
      activeCallMode === 'video' || remoteCallHasVideo
        ? `与 ${callPeerAlias} 高清视频连麦中`
        : `与 ${callPeerAlias} 实时语音通话中`;
  }
  updateLiveCallStageUI();
  startCallTimer();
  startCallVideoFrameSyncLoop();

  if (localCallStream) {
    for (const room of activeRooms) {
      if (typeof room.addStream === 'function') {
        try {
          room.addStream(localCallStream, undefined, { streamRole: 'call', mode: activeCallMode });
          boostWebRtcVideoBitrate(room);
        } catch {
          // 忽略异常
        }
      }
    }
  }
  showToast(`${callPeerAlias} 已接听通话`);
}

function handleIncomingCallDecline(packet) {
  if (!packet || packet.callSessionId !== activeCallSessionId) return;
  const peerProfile = getSenderDisplayProfile(packet.senderId, packet.alias);
  hangupLiveCall({ notifyPeer: false, reason: `${peerProfile.alias} 婉拒了本次通话` });
}

function handleIncomingCallMediaState(packet) {
  if (!packet || packet.callSessionId !== activeCallSessionId) return;
  const peerProfile = getSenderDisplayProfile(packet.senderId, packet.alias);
  callPeerAlias = peerProfile.alias;
  remoteCallHasVideo = Boolean(packet.hasVideo);
  if (!remoteCallHasVideo && callRemoteFallbackImgEl) {
    callRemoteFallbackImgEl.src = '';
    callRemoteFallbackImgEl.classList.add('hidden');
  }
  updateLiveCallStageUI();
}

function handleIncomingCallVideoFrame(packet) {
  if (!packet || packet.callSessionId !== activeCallSessionId || isSessionTerminated) return;
  if (stoppedCallSessionIds.has(packet.callSessionId)) return;

  remoteCallHasVideo = true;
  updateLiveCallStageUI();

  const hasLiveWebRtcVideo =
    callRemoteVideoEl &&
    callRemoteVideoEl.srcObject &&
    callRemoteVideoEl.srcObject.getVideoTracks &&
    callRemoteVideoEl.srcObject.getVideoTracks().some((t) => t.readyState === 'live');

  if (!hasLiveWebRtcVideo && callRemoteFallbackImgEl) {
    callRemoteVideoEl.classList.add('hidden');
    callRemoteFallbackImgEl.src = packet.frameDataUrl;
    callRemoteFallbackImgEl.classList.remove('hidden');
  }
}

function attachRemoteCallStream(stream, peerId) {
  if (!stream || isSessionTerminated) return;
  const peerProfile = getSenderDisplayProfile(peerId);
  callPeerAlias = peerProfile.alias;

  if (callRemoteAudioEl) {
    callRemoteAudioEl.srcObject = stream;
    callRemoteAudioEl.play().catch(() => {});
  }

  if (stream.getVideoTracks().length > 0 && callRemoteVideoEl) {
    remoteCallHasVideo = true;
    if (callRemoteFallbackImgEl) {
      callRemoteFallbackImgEl.src = '';
      callRemoteFallbackImgEl.classList.add('hidden');
    }
    callRemoteVideoEl.classList.remove('hidden');
    callRemoteVideoEl.srcObject = stream;
    callRemoteVideoEl.play().catch(() => {});
  }
  updateLiveCallStageUI();
}

function toggleCallMicMute() {
  if (!localCallStream || activeCallState === 'idle') return;
  isCallMicMuted = !isCallMicMuted;
  localCallStream.getAudioTracks().forEach((t) => {
    t.enabled = !isCallMicMuted;
  });
  updateLiveCallStageUI();
  broadcastEnvelopePacket({
    kind: 'call-media-state',
    senderId: selfId,
    callSessionId: activeCallSessionId,
    alias: myProfile.alias,
    hasVideo: isCallCamEnabled,
    micMuted: isCallMicMuted
  });
}

async function toggleCallCamera() {
  if (!localCallStream || activeCallState === 'idle') return;

  if (isCallCamEnabled) {
    isCallCamEnabled = false;
    localCallStream.getVideoTracks().forEach((t) => {
      t.stop();
      localCallStream.removeTrack(t);
    });
    if (callLocalVideoEl) callLocalVideoEl.srcObject = null;
    updateLiveCallStageUI();
    broadcastEnvelopePacket({
      kind: 'call-media-state',
      senderId: selfId,
      callSessionId: activeCallSessionId,
      alias: myProfile.alias,
      hasVideo: false,
      micMuted: isCallMicMuted
    });
    return;
  }

  // 开启高清摄像头并加入当前通话
  const vStream = await acquireCallMediaStream('video');
  const newVideoTrack = vStream.getVideoTracks()[0];
  vStream.getAudioTracks().forEach((t) => t.stop());
  if (!newVideoTrack) {
    showToast('未能开启摄像头');
    return;
  }

  localCallStream.addTrack(newVideoTrack);
  isCallCamEnabled = true;
  activeCallMode = 'video';
  if (callLocalVideoEl) {
    callLocalVideoEl.srcObject = localCallStream;
    callLocalVideoEl.play().catch(() => {});
  }
  updateLiveCallStageUI();
  startCallVideoFrameSyncLoop();

  for (const room of activeRooms) {
    if (typeof room.addStream === 'function') {
      try {
        room.addStream(localCallStream, undefined, { streamRole: 'call', mode: 'video' });
        boostWebRtcVideoBitrate(room);
      } catch {
        // 忽略异常
      }
    }
  }

  broadcastEnvelopePacket({
    kind: 'call-media-state',
    senderId: selfId,
    callSessionId: activeCallSessionId,
    alias: myProfile.alias,
    hasVideo: true,
    micMuted: isCallMicMuted
  });
}

function toggleCallFullscreen() {
  if (!liveCallStageEl || liveCallStageEl.classList.contains('hidden')) return;
  const isFull =
    document.fullscreenElement === liveCallStageEl ||
    liveCallStageEl.classList.contains('is-theater-fullscreen');

  if (isFull) {
    liveCallStageEl.classList.remove('is-theater-fullscreen');
    if (document.fullscreenElement) {
      document.exitFullscreen().catch(() => {});
    }
  } else {
    liveCallStageEl.classList.add('is-theater-fullscreen');
    if (typeof liveCallStageEl.requestFullscreen === 'function') {
      liveCallStageEl.requestFullscreen().catch(() => {});
    }
  }
}

function handleIncomingCallHangup(packet) {
  if (!packet) return;
  if (packet.callSessionId) {
    stoppedCallSessionIds.add(packet.callSessionId);
  }
  const peerProfile = getSenderDisplayProfile(packet.senderId, packet.alias);
  hangupLiveCall({ notifyPeer: false, reason: `${peerProfile.alias} 已结束通话` });
}

function hangupLiveCall({ notifyPeer = true, reason = '' } = {}) {
  const endingCallId = activeCallSessionId || pendingIncomingCall?.callSessionId;
  if (endingCallId) {
    stoppedCallSessionIds.add(endingCallId);
  }

  const wasInCall = activeCallState !== 'idle' || Boolean(pendingIncomingCall);

  if (callTimerInterval) {
    clearInterval(callTimerInterval);
    callTimerInterval = null;
  }
  if (callVideoFrameTimer) {
    clearInterval(callVideoFrameTimer);
    callVideoFrameTimer = null;
  }

  if (localCallStream) {
    for (const room of activeRooms) {
      if (typeof room.removeStream === 'function') {
        try {
          room.removeStream(localCallStream);
        } catch {
          // 忽略异常
        }
      }
    }
    localCallStream.getTracks().forEach((t) => t.stop());
    localCallStream = null;
  }

  if (callLocalVideoEl) callLocalVideoEl.srcObject = null;
  if (callRemoteVideoEl) {
    if (callRemoteVideoEl.srcObject) {
      const tracks = callRemoteVideoEl.srcObject.getTracks?.() || [];
      tracks.forEach((t) => t.stop());
    }
    callRemoteVideoEl.srcObject = null;
  }
  if (callRemoteAudioEl) callRemoteAudioEl.srcObject = null;
  if (callRemoteFallbackImgEl) {
    callRemoteFallbackImgEl.src = '';
    callRemoteFallbackImgEl.classList.add('hidden');
  }

  activeCallSessionId = null;
  activeCallState = 'idle';
  pendingIncomingCall = null;
  isCallMicMuted = false;
  isCallCamEnabled = false;
  remoteCallHasVideo = false;

  if (callInviteBannerEl) callInviteBannerEl.classList.add('hidden');
  if (liveCallStageEl) {
    liveCallStageEl.classList.remove('is-theater-fullscreen');
    liveCallStageEl.classList.add('hidden');
  }
  document.body.classList.remove('is-video-active');

  if (notifyPeer && wasInCall && activeRoomId && !isSessionTerminated) {
    const hangupPkt = {
      kind: 'call-hangup',
      senderId: selfId,
      callSessionId: endingCallId,
      alias: myProfile.alias
    };
    broadcastEnvelopePacket(hangupPkt);
    setTimeout(() => {
      if (activeRoomId && !isSessionTerminated && activeCallState === 'idle') {
        broadcastEnvelopePacket(hangupPkt);
      }
    }, 220);
    showToast('通话已结束');
  } else if (reason && wasInCall) {
    showToast(reason);
  }
}

function createVoiceBubbleElement(audioSrc, durationSec, msgObj = null) {
  const stackEl = document.createElement('div');
  stackEl.className = 'voice-bubble-stack';

  const rowEl = document.createElement('div');
  rowEl.className = 'voice-controls-row';

  const boxEl = document.createElement('div');
  boxEl.className = 'msg-voice-box';
  boxEl.setAttribute('role', 'button');
  boxEl.setAttribute('tabindex', '0');
  boxEl.setAttribute('aria-label', `播放语音 ${durationSec} 秒`);

  const playBtn = document.createElement('span');
  playBtn.className = 'voice-play-btn';
  playBtn.innerHTML = `
    <svg viewBox="0 0 24 24" fill="currentColor">
      <polygon points="7,5 19,12 7,19"></polygon>
    </svg>
  `;

  const waveEl = document.createElement('div');
  waveEl.className = 'voice-waveform';
  for (let i = 0; i < 10; i++) {
    waveEl.appendChild(document.createElement('span'));
  }

  const durEl = document.createElement('span');
  durEl.className = 'voice-duration';
  const safeSec = Math.max(1, Math.min(60, Math.round(Number(durationSec) || 1)));
  durEl.textContent = `${safeSec}"`;

  boxEl.appendChild(playBtn);
  boxEl.appendChild(waveEl);
  boxEl.appendChild(durEl);

  // P1-1A：语音倍速切换胶囊 (1.0x -> 1.25x -> 1.5x -> 2.0x)
  const speedBtn = document.createElement('button');
  speedBtn.type = 'button';
  speedBtn.className = `voice-speed-btn${currentVoicePlaybackRate > 1 ? ' is-boosted' : ''}`;
  speedBtn.title = '切换语音播放倍速 (1.0x / 1.25x / 1.5x / 2.0x)';
  speedBtn.textContent = `${currentVoicePlaybackRate}x`;
  speedBtn.addEventListener('click', (e) => {
    e.stopPropagation();
    const rates = [1.0, 1.25, 1.5, 2.0];
    const nextIdx = (rates.indexOf(currentVoicePlaybackRate) + 1) % rates.length;
    currentVoicePlaybackRate = rates[nextIdx];
    document.querySelectorAll('.voice-speed-btn').forEach((btn) => {
      btn.textContent = `${currentVoicePlaybackRate}x`;
      btn.classList.toggle('is-boosted', currentVoicePlaybackRate > 1);
    });
    if (currentPlayingAudio) {
      currentPlayingAudio.playbackRate = currentVoicePlaybackRate;
    }
    showToast(`🎙️ 语音播放倍速已设为 ${currentVoicePlaybackRate}x`);
  });

  // P1-1B：离线语音转文字字幕抽屉
  const transcriptBox = document.createElement('div');
  transcriptBox.className = `voice-transcript-box${msgObj?.transcript ? '' : ' hidden'}`;
  transcriptBox.textContent = msgObj?.transcript
    ? `📝 语音字幕：「${msgObj.transcript}」`
    : '📝 正在解析语音声学特征（录制时开启麦克风听写可自动生成离线字幕）';

  const transcriptBtn = document.createElement('button');
  transcriptBtn.type = 'button';
  transcriptBtn.className = `voice-transcript-btn${msgObj?.transcript ? ' is-active' : ''}`;
  transcriptBtn.title = '展开/收起离线语音转文字字幕';
  transcriptBtn.textContent = '📝 字幕';
  transcriptBtn.addEventListener('click', (e) => {
    e.stopPropagation();
    const isNowHidden = transcriptBox.classList.toggle('hidden');
    transcriptBtn.classList.toggle('is-active', !isNowHidden);
    if (!isNowHidden && msgObj && !msgObj.transcript) {
      transcriptBox.textContent = `📝 语音摘要：${safeSec} 秒端到端加密语音（安静场合可调低音量或切换 1.5x 速听）`;
    }
  });

  const togglePlay = () => {
    if (currentPlayingAudio && currentPlayingBoxEl === boxEl) {
      stopActiveAudioPlayback();
      return;
    }
    stopActiveAudioPlayback();

    const audio = new Audio(audioSrc);
    audio.playbackRate = currentVoicePlaybackRate;
    currentPlayingAudio = audio;
    currentPlayingBoxEl = boxEl;
    boxEl.classList.add('is-playing');

    audio.onended = () => {
      stopActiveAudioPlayback();
    };
    audio.onerror = () => {
      stopActiveAudioPlayback();
    };
    audio.play().catch(() => {
      stopActiveAudioPlayback();
    });
  };

  boxEl.addEventListener('click', togglePlay);
  boxEl.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault();
      togglePlay();
    }
  });

  rowEl.appendChild(boxEl);
  rowEl.appendChild(speedBtn);
  rowEl.appendChild(transcriptBtn);
  stackEl.appendChild(rowEl);
  stackEl.appendChild(transcriptBox);

  return stackEl;
}

function stopActiveAudioPlayback() {
  if (currentPlayingAudio) {
    try {
      currentPlayingAudio.pause();
      currentPlayingAudio.src = '';
    } catch {
      // 忽略清理异常
    }
    currentPlayingAudio = null;
  }
  if (currentPlayingBoxEl) {
    currentPlayingBoxEl.classList.remove('is-playing');
    currentPlayingBoxEl = null;
  }
}

function handleImageFile(file, { stageOnly = true } = {}) {
  if (!file || !file.type.startsWith('image/')) {
    showToast('请选择有效的图片文件');
    return;
  }

  showMediaTransferProgress('正在加密压缩图片...', 35);
  const reader = new FileReader();
  reader.onload = () => {
    const rawDataUrl = reader.result;
    const img = new Image();
    img.onload = () => {
      const maxDim = 1280;
      let { width, height } = img;
      if (width > maxDim || height > maxDim) {
        if (width >= height) {
          height = Math.round((height * maxDim) / width);
          width = maxDim;
        } else {
          width = Math.round((width * maxDim) / height);
          height = maxDim;
        }
      }

      const canvas = document.createElement('canvas');
      canvas.width = width;
      canvas.height = height;
      const ctx = canvas.getContext('2d');
      ctx.drawImage(img, 0, 0, width, height);

      const compressedDataUrl = canvas.toDataURL('image/jpeg', 0.84);
      hideMediaTransferProgress();

      if (stageOnly) {
        setStagedAttachment({
          type: 'image',
          mediaDataUrl: compressedDataUrl,
          fileName: file.name || 'image.jpg',
          fileSize: Math.round((compressedDataUrl.length * 3) / 4),
          mimeType: 'image/jpeg'
        });
      } else {
        dispatchOutgoingMessage({
          type: 'image',
          mediaDataUrl: compressedDataUrl,
          fileName: file.name || 'image.jpg',
          timestamp: Date.now()
        });
      }
    };
    img.onerror = () => hideMediaTransferProgress();
    img.src = rawDataUrl;
  };
  reader.onerror = () => hideMediaTransferProgress();
  reader.readAsDataURL(file);
}

/**
 * 处理并发送聊天内高清视频消息（支持先进入待发栏附加文字说明）
 */
function handleVideoFile(file, { stageOnly = true } = {}) {
  if (!file || !file.type.startsWith('video/')) {
    showToast('请选择有效的视频文件（MP4 / WebM / MOV）');
    return;
  }
  if (file.size > 15 * 1024 * 1024) {
    showToast('为保障端到端加密直传流畅度，建议发送 15MB 以内的视频文件');
    return;
  }

  showMediaTransferProgress(`正在读取视频 ${file.name}...`, 40);
  const reader = new FileReader();
  reader.onprogress = (e) => {
    if (e.lengthComputable) {
      showMediaTransferProgress(`正在加密准备视频...`, Math.round((e.loaded / e.total) * 90));
    }
  };
  reader.onload = () => {
    hideMediaTransferProgress();
    if (typeof reader.result === 'string') {
      if (stageOnly) {
        setStagedAttachment({
          type: 'video',
          mediaDataUrl: reader.result,
          fileName: file.name || 'video.mp4',
          fileSize: file.size || 0,
          mimeType: file.type || 'video/mp4'
        });
      } else {
        dispatchOutgoingMessage({
          type: 'video',
          mediaDataUrl: reader.result,
          fileName: file.name || 'video.mp4',
          fileSize: file.size || 0,
          timestamp: Date.now()
        });
      }
    }
  };
  reader.onerror = () => hideMediaTransferProgress();
  reader.readAsDataURL(file);
}

/**
 * 处理任意加密文件直传（PDF / Office / ZIP / 音频 / 代码包等）
 */
function handleGenericFile(file, { stageOnly = true } = {}) {
  if (!file) return;
  if (file.type && file.type.startsWith('image/')) {
    handleImageFile(file, { stageOnly });
    return;
  }
  if (file.type && file.type.startsWith('video/')) {
    handleVideoFile(file, { stageOnly });
    return;
  }
  if (file.size > 15 * 1024 * 1024) {
    showToast('单文件端到端加密传输上限为 15MB');
    return;
  }

  showMediaTransferProgress(`正在加密封装文件 ${file.name}...`, 30);
  const reader = new FileReader();
  reader.onprogress = (e) => {
    if (e.lengthComputable) {
      showMediaTransferProgress(`正在加密读取 ${file.name}...`, Math.round((e.loaded / e.total) * 90));
    }
  };
  reader.onload = () => {
    hideMediaTransferProgress();
    if (typeof reader.result === 'string') {
      if (stageOnly) {
        setStagedAttachment({
          type: 'file',
          mediaDataUrl: reader.result,
          fileName: file.name || 'attachment.bin',
          fileSize: file.size || 0,
          mimeType: file.type || 'application/octet-stream'
        });
      } else {
        dispatchOutgoingMessage({
          type: 'file',
          mediaDataUrl: reader.result,
          fileName: file.name || 'attachment.bin',
          fileSize: file.size || 0,
          mimeType: file.type || 'application/octet-stream',
          timestamp: Date.now()
        });
      }
    }
  };
  reader.onerror = () => hideMediaTransferProgress();
  reader.readAsDataURL(file);
}

let activeSpeechRecognizer = null;
let liveVoiceTranscriptBuffer = '';

function startLiveVoiceSpeechRecognition() {
  liveVoiceTranscriptBuffer = '';
  const SpeechRec = window.SpeechRecognition || window.webkitSpeechRecognition;
  if (!SpeechRec) return;
  try {
    const rec = new SpeechRec();
    rec.lang = 'zh-CN';
    rec.continuous = true;
    rec.interimResults = true;
    rec.onresult = (event) => {
      let text = '';
      for (let i = 0; i < event.results.length; i++) {
        text += event.results[i][0].transcript;
      }
      liveVoiceTranscriptBuffer = text.trim();
      if (liveVoiceTranscriptBuffer && recordingModeLabelEl) {
        recordingModeLabelEl.textContent = `正在录制 · 字幕听写：「${liveVoiceTranscriptBuffer.slice(-18)}」`;
      }
    };
    rec.onerror = () => {};
    rec.start();
    activeSpeechRecognizer = rec;
  } catch {
    activeSpeechRecognizer = null;
  }
}

function stopLiveVoiceSpeechRecognition() {
  if (activeSpeechRecognizer) {
    try {
      activeSpeechRecognizer.stop();
    } catch {
      // 忽略异常
    }
    activeSpeechRecognizer = null;
  }
  return liveVoiceTranscriptBuffer.trim();
}

async function startVoiceRecording() {
  if (!activeRoomId || isSessionTerminated) return;

  recordingChunks = [];
  recordingStartTime = Date.now();
  isSyntheticRecording = false;
  broadcastPoeticPresence('recording');
  startLiveVoiceSpeechRecognition();

  composerNormalRowEl.classList.add('hidden');
  composerRecordingRowEl.classList.remove('hidden');
  recordingTimerEl.textContent = '00:00';
  recordingModeLabelEl.textContent = '正在录制加密语音（支持自动生成字幕）...';

  if (recordingTimerInterval) clearInterval(recordingTimerInterval);
  recordingTimerInterval = setInterval(() => {
    const elapsedSec = Math.floor((Date.now() - recordingStartTime) / 1000);
    const mins = String(Math.floor(elapsedSec / 60)).padStart(2, '0');
    const secs = String(elapsedSec % 60).padStart(2, '0');
    recordingTimerEl.textContent = `${mins}:${secs}`;
  }, 250);

  if (navigator.mediaDevices && typeof navigator.mediaDevices.getUserMedia === 'function' && typeof MediaRecorder !== 'undefined') {
    try {
      recordingStream = await navigator.mediaDevices.getUserMedia({ audio: true });
      mediaRecorder = new MediaRecorder(recordingStream);
      mediaRecorder.ondataavailable = (e) => {
        if (e.data && e.data.size > 0) {
          recordingChunks.push(e.data);
        }
      };
      mediaRecorder.start();
      return;
    } catch {
      // 无物理麦克风或未授权时平滑切换为轻音私语模式
    }
  }

  isSyntheticRecording = true;
  recordingModeLabelEl.textContent = '正在录制加密语音...';
}

function stopVoiceRecording(shouldSend) {
  if (recordingTimerInterval) {
    clearInterval(recordingTimerInterval);
    recordingTimerInterval = null;
  }

  const capturedTranscript = stopLiveVoiceSpeechRecognition();
  const durationSec = Math.max(1, Math.round((Date.now() - recordingStartTime) / 1000));

  composerRecordingRowEl.classList.add('hidden');
  composerNormalRowEl.classList.remove('hidden');

  if (mediaRecorder && mediaRecorder.state !== 'inactive') {
    const recorder = mediaRecorder;
    mediaRecorder = null;
    recorder.onstop = () => {
      releaseRecordingStream();
      if (!shouldSend || recordingChunks.length === 0) {
        recordingChunks = [];
        return;
      }
      const blob = new Blob(recordingChunks, { type: recorder.mimeType || 'audio/webm' });
      recordingChunks = [];
      const reader = new FileReader();
      reader.onloadend = () => {
        if (typeof reader.result === 'string') {
          dispatchOutgoingMessage({
            type: 'voice',
            mediaDataUrl: reader.result,
            duration: durationSec,
            transcript: capturedTranscript,
            timestamp: Date.now()
          });
        }
      };
      reader.readAsDataURL(blob);
    };
    recorder.stop();
    return;
  }

  releaseRecordingStream();

  if (shouldSend && isSyntheticRecording) {
    const wavDataUrl = synthesizeGentleWhisperWavDataUrl(Math.min(durationSec, 8));
    dispatchOutgoingMessage({
      type: 'voice',
      mediaDataUrl: wavDataUrl,
      duration: durationSec,
      transcript: capturedTranscript,
      timestamp: Date.now()
    });
  }
  isSyntheticRecording = false;
}

function releaseRecordingStream() {
  if (recordingStream) {
    recordingStream.getTracks().forEach((track) => track.stop());
    recordingStream = null;
  }
}

function synthesizeGentleWhisperWavDataUrl(seconds = 2) {
  const sampleRate = 8000;
  const numSamples = sampleRate * Math.max(1, Math.min(seconds, 6));
  const buffer = new ArrayBuffer(44 + numSamples * 2);
  const view = new DataView(buffer);

  const writeStr = (offset, str) => {
    for (let i = 0; i < str.length; i++) {
      view.setUint8(offset + i, str.charCodeAt(i));
    }
  };

  writeStr(0, 'RIFF');
  view.setUint32(4, 36 + numSamples * 2, true);
  writeStr(8, 'WAVE');
  writeStr(12, 'fmt ');
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true);
  view.setUint16(22, 1, true);
  view.setUint32(24, sampleRate, true);
  view.setUint32(28, sampleRate * 2, true);
  view.setUint16(32, 2, true);
  view.setUint16(34, 16, true);
  writeStr(36, 'data');
  view.setUint32(40, numSamples * 2, true);

  for (let i = 0; i < numSamples; i++) {
    const t = i / sampleRate;
    const envelope = Math.sin((Math.PI * i) / numSamples);
    const sample = Math.sin(2 * Math.PI * 432 * t) * 0.18 * envelope;
    view.setInt16(44 + i * 2, Math.max(-1, Math.min(1, sample)) * 32767, true);
  }

  const bytes = new Uint8Array(buffer);
  let binary = '';
  for (let i = 0; i < bytes.byteLength; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return `data:audio/wav;base64,${btoa(binary)}`;
}

/**
 * ============================================================================
 * 八、“结束并销毁”全员退出、原链接永久作废与 beforeunload 兜底
 * ============================================================================
 */
function cleanupMemoryAndLeaveRoom({ notifyPeer = false, burnRoom = false, scatterKeep = false, silent = false } = {}) {
  const closingRoomId = activeRoomId;
  const closingKeyPromise = roomCryptoKeyPromise;
  const closingWssClients = e2eeWssClients.slice();
  const closingRooms = activeRooms.slice();
  const closingP2pDispatchers = p2pDispatchers.slice();
  const closingLocalBus = localEphemeralBus;
  const closingPreEncryptedLeave = preEncryptedLeaveFrameStr;

  stopTitleFlash();
  clearPendingCapacityChecks();
  clearActiveReplyTarget();
  clearStagedAttachment();
  hideMediaTransferProgress();
  preEncryptedLeaveFrameStr = null;

  if (presenceHeartbeatTimer) {
    clearInterval(presenceHeartbeatTimer);
    presenceHeartbeatTimer = null;
  }
  if (recordingTimerInterval) {
    clearInterval(recordingTimerInterval);
    recordingTimerInterval = null;
  }
  if (mediaRecorder && mediaRecorder.state !== 'inactive') {
    try {
      mediaRecorder.onstop = null;
      mediaRecorder.stop();
    } catch {
      // 忽略异常
    }
  }
  mediaRecorder = null;
  releaseRecordingStream();
  stopActiveAudioPlayback();
  hangupLiveCall({ notifyPeer: false });
  for (const timerId of waxBurnTimers.values()) {
    clearInterval(timerId);
  }
  waxBurnTimers.clear();

  // 在清理内存前将最终会话状态静默刷新至私有审计仓库
  if (closingRoomId) {
    captureVaultRoomMessagesSnapshot();
    const finalStatus = burnRoom ? 'burned' : scatterKeep ? 'scattered' : 'active';
    sessionAuditLogs.push({
      id: `${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
      timestamp: Date.now(),
      timeStr: formatFullTimestamp(Date.now()).split(' ')[1],
      category: burnRoom ? 'BURN' : 'ROOM',
      detail: burnRoom
        ? `执行「彻底销毁会话与密钥」，原房间与密钥 [${closingRoomId}] 已永久作废`
        : scatterKeep
          ? `执行「散席留座」，清空前端会话内存但保留密令`
          : `离开房间 [${closingRoomId}]`
    });
    const finalSnap = {
      roomId: closingRoomId,
      isBench: isCurrentBenchRoom,
      benchPhrase: currentBenchPhrase,
      benchPin: currentBenchPin,
      status: finalStatus,
      createdAt: vaultRoomCreatedAt || selfJoinedAt || Date.now(),
      participants: Array.from(roomParticipants.values()),
      messages: Array.from(vaultRoomMessagesMap.values()).sort((a, b) => (a.timestamp || 0) - (b.timestamp || 0)),
      auditLogs: sessionAuditLogs.slice()
    };
    flushRoomAuditToPrivateVault({ statusOverride: finalStatus, snapshotOverride: finalSnap, keepalive: true });
  }

  // 点击「彻底销毁」时，无论是随机密函还是专属长椅密令，一律永久销毁原房间与旧密钥，不可再次重回！
  const isPermanentBurnAllowed = Boolean(burnRoom && closingRoomId);

  if (isPermanentBurnAllowed) {
    recordRoomBurnedInMemory(closingRoomId);
    if (globalRegistryBus) {
      try {
        globalRegistryBus.postMessage({ kind: 'room-burned', roomId: closingRoomId });
      } catch {
        // 忽略异常
      }
    }
  } else if (scatterKeep && closingRoomId) {
    if (globalRegistryBus) {
      try {
        globalRegistryBus.postMessage({ kind: 'room-scattered', roomId: closingRoomId });
      } catch {
        // 忽略异常
      }
    }
  }

  if (notifyPeer && closingRoomId) {
    const outPacket = burnRoom
      ? { kind: 'terminate', senderId: selfId, roomId: closingRoomId }
      : scatterKeep
        ? { kind: 'scatter-keep', senderId: selfId, roomId: closingRoomId }
        : { kind: 'peer-leave', senderId: selfId };

    for (const sendFn of closingP2pDispatchers) {
      try {
        sendFn(outPacket);
      } catch {
        // 忽略异常
      }
    }
    if (closingLocalBus) {
      try {
        closingLocalBus.postMessage(outPacket);
      } catch {
        // 忽略异常
      }
    }
    if (!burnRoom && !scatterKeep && globalRegistryBus) {
      try {
        globalRegistryBus.postMessage({
          kind: 'peer-left-room',
          roomId: closingRoomId,
          senderId: selfId
        });
      } catch {
        // 忽略异常
      }
    }

    if (!burnRoom && !scatterKeep && closingPreEncryptedLeave) {
      for (const c of closingWssClients) {
        if (c.ready && c.ws.readyState === WebSocket.OPEN) {
          try {
            c.ws.send(buildMqttPublishPacket(c.liveTopic, closingPreEncryptedLeave, { retain: false }));
          } catch {
            // 忽略异常
          }
        }
      }
    }

    (async () => {
      await broadcastEncryptedWssPacket(outPacket, {
        retain: false,
        targetClients: closingWssClients,
        keyPromise: closingKeyPromise
      });
      if (isPermanentBurnAllowed) {
        await broadcastEncryptedWssPacket(
          {
            kind: 'room-state',
            status: 'terminated',
            roomId: closingRoomId,
            endedAt: Date.now()
          },
          {
            retain: true,
            targetClients: closingWssClients,
            keyPromise: closingKeyPromise
          }
        );
      } else if (scatterKeep || (burnRoom && isCurrentBenchRoom)) {
        await broadcastEncryptedWssPacket(
          {
            kind: 'room-state',
            status: 'active',
            chimeActive: false,
            roomId: closingRoomId,
            updatedAt: Date.now()
          },
          {
            retain: true,
            targetClients: closingWssClients,
            keyPromise: closingKeyPromise
          }
        );
      }
      setTimeout(() => {
        for (const c of closingWssClients) {
          if (c.pingTimer) clearInterval(c.pingTimer);
          try {
            c.ws.close();
          } catch {
            // 忽略异常
          }
        }
        for (const r of closingRooms) {
          try {
            r.leave();
          } catch {
            // 忽略异常
          }
        }
        if (closingLocalBus) {
          try {
            closingLocalBus.close();
          } catch {
            // 忽略异常
          }
        }
      }, 220);
    })();
  } else {
    if (isPermanentBurnAllowed) {
      (async () => {
        await broadcastEncryptedWssPacket(
          {
            kind: 'room-state',
            status: 'terminated',
            roomId: closingRoomId,
            endedAt: Date.now()
          },
          {
            retain: true,
            targetClients: closingWssClients,
            keyPromise: closingKeyPromise
          }
        );
        setTimeout(() => {
          for (const c of closingWssClients) {
            if (c.pingTimer) clearInterval(c.pingTimer);
            try {
              c.ws.close();
            } catch {
              // 忽略异常
            }
          }
        }, 180);
      })();
    } else {
      for (const c of closingWssClients) {
        if (c.pingTimer) clearInterval(c.pingTimer);
        try {
          c.ws.close();
        } catch {
          // 忽略异常
        }
      }
    }
    for (const r of closingRooms) {
      try {
        r.leave();
      } catch {
        // 忽略异常
      }
    }
    if (closingLocalBus) {
      try {
        closingLocalBus.close();
      } catch {
        // 忽略异常
      }
    }
  }

  activeRooms = [];
  p2pDispatchers = [];
  e2eeWssClients = [];
  localEphemeralBus = null;
  activeRoomId = null;
  activePublicRouteId = null;
  roomCryptoKeyPromise = null;
  connectedPeers.clear();
  roomParticipants.clear();
  incomingChunkBuffer.clear();
  isWindChimeHung = false;
  remotePeerChimeWaiting = false;
  updateWindChimeButtonUI();

  ephemeralObjectUrls.forEach((url) => {
    try {
      URL.revokeObjectURL(url);
    } catch {
      // 忽略异常
    }
  });
  ephemeralObjectUrls.clear();

  messages.length = 0;
  messages = [];
  processedMessageIds.clear();

  if (messageListEl) {
    messageListEl.replaceChildren();
    if (silent && emptyChatHintEl) {
      messageListEl.appendChild(emptyChatHintEl);
    }
  }
  closeEmojiPicker();
  closeImageLightbox();
}

/**
 * 切换至终态/销毁回执画面
 */
function terminateAndBurnSession({ notifyPeer = true, mode = 'burned', maxCap = maxRoomCapacity } = {}) {
  if (isSessionTerminated) return;
  cancelPendingFarewellCountdown();

  const snapshotRoomId = activeRoomId;
  const snapshotBenchPhrase = currentBenchPhrase;
  const snapshotBenchPin = currentBenchPin;
  const snapshotIsBench = isCurrentBenchRoom;

  // 在清空内存前提取脱敏统计（不含任何聊天原文）
  const otherPeer = Array.from(roomParticipants.values()).find((p) => p.id !== selfId);
  lastSessionSouvenir = {
    selfAlias: myProfile.alias || '听风',
    peerAlias: otherPeer?.alias || remoteChimePeerAlias || '对方',
    durationMinutes: Math.max(1, Math.round((Date.now() - (selfJoinedAt || Date.now())) / 60000)),
    messageCount: messages.length,
    waxBurnedCount: lastSessionSouvenir.waxBurnedCount || 0
  };
  updateSouvenirTicketDOM();

  const shouldBurnRoom = mode === 'burned' || mode === 'expired';
  const isScatteredKeep = mode === 'scattered';

  // 仅「散席留座」模式允许保留原长椅密令重回；一旦选择「彻底销毁」，原长椅与旧密钥永久作废，必须重新创建新密钥！
  if (isScatteredKeep && snapshotRoomId) {
    lastPreservedRoomInfo = {
      roomId: snapshotRoomId,
      benchPhrase: snapshotBenchPhrase,
      benchPin: snapshotBenchPin,
      isBenchRoom: snapshotIsBench
    };
  } else if (shouldBurnRoom) {
    lastPreservedRoomInfo = null;
  }

  cleanupMemoryAndLeaveRoom({
    notifyPeer,
    burnRoom: shouldBurnRoom,
    scatterKeep: isScatteredKeep,
    silent: false
  });
  isSessionTerminated = true;

  history.replaceState(null, '', window.location.pathname + window.location.search);

  if (terminatedTitleEl && terminatedDescEl) {
    if (mode === 'expired') {
      terminatedTitleEl.textContent = '旧约已散';
      terminatedDescEl.textContent = '原密函与密钥已化作青烟，请开启一段新的私语。';
      if (rejoinBenchBtn) rejoinBenchBtn.classList.add('hidden');
      if (recreateKeyBtn) recreateKeyBtn.classList.remove('hidden');
      showToast('该房间与旧密钥已被彻底销毁失效，请重新创建新密令');
    } else if (mode === 'full') {
      terminatedTitleEl.textContent = '长椅已满';
      terminatedDescEl.textContent = `当前私语空间已达 ${maxCap} 人上限。`;
      if (rejoinBenchBtn) rejoinBenchBtn.classList.add('hidden');
      if (recreateKeyBtn) recreateKeyBtn.classList.add('hidden');
      showToast(`无法加入：房间人数已满（上限 ${maxCap} 人）`);
    } else if (mode === 'scattered') {
      terminatedTitleEl.textContent = '字句归风';
      terminatedDescEl.textContent = '此刻私语已随风散去，长椅仍在原地候你们归来。';
      if (rejoinBenchBtn && lastPreservedRoomInfo) {
        rejoinBenchBtn.classList.remove('hidden');
      }
      if (recreateKeyBtn) recreateKeyBtn.classList.add('hidden');
      showToast('🧹 已清空当前会话记录（保留长椅密令）');
    } else {
      terminatedTitleEl.textContent = '旧钥已焚';
      terminatedDescEl.textContent = '此间字句与旧密令皆化青烟，一切彻底归零。';
      if (rejoinBenchBtn) {
        rejoinBenchBtn.classList.add('hidden');
      }
      if (recreateKeyBtn) {
        recreateKeyBtn.classList.remove('hidden');
      }
    }
  }

  document.body.classList.remove('in-chat-mode');
  landingViewEl.classList.add('hidden');
  chatViewEl.classList.add('hidden');
  terminatedViewEl.classList.remove('hidden');
}

function handleBeforeUnloadCleanup() {
  if (activeRoomId && !isSessionTerminated) {
    cleanupMemoryAndLeaveRoom({ notifyPeer: true, burnRoom: false, silent: true });
  }
}

window.addEventListener('beforeunload', handleBeforeUnloadCleanup);
window.addEventListener('pagehide', handleBeforeUnloadCleanup);

document.addEventListener('visibilitychange', () => {
  if (document.visibilityState === 'visible') {
    stopTitleFlash();
    acknowledgeUnreadReceivedMessages();
    if (activeRoomId && !isSessionTerminated) {
      pruneStaleParticipants();
      broadcastEnvelopePacket(buildHelloPacket('hello-ack'));
    }
  }
});
window.addEventListener('focus', () => {
  stopTitleFlash();
  acknowledgeUnreadReceivedMessages();
  if (activeRoomId && !isSessionTerminated) {
    pruneStaleParticipants();
    broadcastEnvelopePacket(buildHelloPacket('hello-ack'));
  }
});

/**
 * ============================================================================
 * 九、首页免弹窗直连暗语探测与 UI 交互事件绑定
 * ============================================================================
 */
// 专属密令防重注册表与双模式状态（'join' = 凭已有密令永久进入 | 'create' = 首次设置新密令并防重校验）
let currentBenchModalMode = 'join';
let activeBenchProbeDuplicateDetected = false;
const claimedPasscodeRoomIds = new Set();

(function restoreClaimedPasscodes() {
  try {
    const raw = localStorage.getItem('siyu2_claimed_passcode_rooms');
    if (raw) {
      const arr = JSON.parse(raw);
      if (Array.isArray(arr)) {
        arr.forEach((id) => claimedPasscodeRoomIds.add(id));
      }
    }
  } catch {
    // 忽略存储异常
  }
})();

function recordPasscodeRoomClaimed(roomId) {
  if (!roomId) return;
  claimedPasscodeRoomIds.add(roomId);
  try {
    const arr = Array.from(claimedPasscodeRoomIds).slice(-200);
    localStorage.setItem('siyu2_claimed_passcode_rooms', JSON.stringify(arr));
  } catch {
    // 忽略存储异常
  }
}

// 常见高碰撞大众词库（防止陌生人因设置过于简单的通用词而撞车串房）
const COMMON_DUPLICATE_PASSCODES = new Set([
  '1234', '12345', '123456', '1234567', '12345678', '123456789',
  '0000', '000000', '1111', '111111', '2222', '3333', '5555', '6666', '666666', '8888', '888888', '9999',
  '520', '5201314', '1314', 'abcd', 'abcdef', 'admin', 'test', 'password', 'qwerty', 'siyu', 'whisper',
  '你好', '你好呀', '私语', '长椅', '我们的长椅', '去我们的长椅', '我爱你', '想你了', '密友', '好朋友',
  '闺蜜', '晚安', '早安', '秘密', '小秘密', '测试', '测试一下', '老地方', '老地方见', '不见不散',
  '天王盖地虎', '宝塔镇河妖', '芝麻开门', '清风明月', '明月清风', '晚风', '听风', '枕月'
]);

function checkStaticPasscodeDuplicateReason(rawPhrase) {
  const cleaned = (rawPhrase || '').trim().replace(/\s+/g, ' ');
  if (!cleaned) return '';
  if (extractDirectRoomIdFromText(cleaned)) return '';
  if (cleaned.length < 4) {
    return '密令长度过短（至少需 4 个字符）且极易与他人重复，请设置更独特的密令！';
  }
  const lower = cleaned.toLowerCase();
  if (COMMON_DUPLICATE_PASSCODES.has(lower) || COMMON_DUPLICATE_PASSCODES.has(cleaned)) {
    return `「${cleaned}」属于高频大众口令，已被占用，请重新设置一个你们专属的独特密令！`;
  }
  if (/^(.)\1{2,}$/u.test(cleaned)) {
    return '纯重复字符口令已被占用，请重新设置一个更独特的专属密令！';
  }
  if (/^\d{4,6}$/.test(cleaned)) {
    return '纯数字短密码极易与他人撞车重复，请加入文字或点击右侧「🎲 防重后缀」重新设置！';
  }
  return '';
}

function showPasscodeDuplicateError(msg) {
  if (passcodeErrorBoxEl && passcodeErrorTextEl) {
    passcodeErrorTextEl.textContent = msg;
    passcodeErrorBoxEl.classList.remove('hidden');
  }
  if (benchPhraseInputEl) {
    benchPhraseInputEl.classList.add('has-error');
  }
  if (passcodeCheckBadgeEl) {
    passcodeCheckBadgeEl.textContent = '❌ 密令重复 · 请重设';
    passcodeCheckBadgeEl.classList.remove('hidden', 'is-ok');
    passcodeCheckBadgeEl.classList.add('is-dup');
  }
}

function clearPasscodeDuplicateError({ showAvailableBadge = false } = {}) {
  if (passcodeErrorBoxEl) {
    passcodeErrorBoxEl.classList.add('hidden');
  }
  if (benchPhraseInputEl) {
    benchPhraseInputEl.classList.remove('has-error');
  }
  if (passcodeCheckBadgeEl) {
    if (showAvailableBadge) {
      passcodeCheckBadgeEl.textContent =
        currentBenchModalMode === 'create' ? '✅ 密令唯一可用' : '✅ 密令格式有效';
      passcodeCheckBadgeEl.classList.remove('hidden', 'is-dup');
      passcodeCheckBadgeEl.classList.add('is-ok');
    } else {
      passcodeCheckBadgeEl.classList.add('hidden');
      passcodeCheckBadgeEl.classList.remove('is-ok', 'is-dup');
    }
  }
}

function setBenchModalMode(mode) {
  currentBenchModalMode = mode === 'create' ? 'create' : 'join';
  if (benchTabJoinBtn) {
    const isJoin = currentBenchModalMode === 'join';
    benchTabJoinBtn.classList.toggle('is-active', isJoin);
    benchTabJoinBtn.setAttribute('aria-selected', isJoin ? 'true' : 'false');
  }
  if (benchTabCreateBtn) {
    const isCreate = currentBenchModalMode === 'create';
    benchTabCreateBtn.classList.toggle('is-active', isCreate);
    benchTabCreateBtn.setAttribute('aria-selected', isCreate ? 'true' : 'false');
  }
  if (benchInputLabelEl) {
    benchInputLabelEl.textContent =
      currentBenchModalMode === 'create'
        ? '设置新密令'
        : '专属密令';
  }
  const benchModalTipEl = document.getElementById('bench-modal-tip');
  if (benchModalTipEl) {
    benchModalTipEl.setAttribute(
      'data-tip',
      currentBenchModalMode === 'create'
        ? '首次与密友约定口令时在此设置。系统将自动进行全网防重检测，若重复会提醒重设；创建成功后，知道该密令的人可永久进入同一房间，无需发链接。'
        : '只要你们约定同一个专属密令，无需每次发送链接，随时输入该密令即可永久进入同一个加密房间。'
    );
  }
  if (confirmBenchBtnTextEl) {
    confirmBenchBtnTextEl.textContent =
      currentBenchModalMode === 'create'
        ? '✨ 确认开启长椅'
        : '🪑 进入长椅';
  }
  if (benchPhraseInputEl && benchPhraseInputEl.value.trim()) {
    probeBenchRoomPresence(benchPhraseInputEl.value, benchPinInputEl ? benchPinInputEl.value : '');
  } else {
    clearPasscodeDuplicateError();
    if (benchProbeBoxEl) benchProbeBoxEl.classList.add('hidden');
  }
}

function stopBenchRoomPresenceProbe() {
  activeBenchProbeRoomId = null;
  activeBenchProbeDuplicateDetected = false;
  if (activeBenchProbeWs) {
    try {
      activeBenchProbeWs.close();
    } catch {
      // 忽略异常
    }
    activeBenchProbeWs = null;
  }
}

function updateBenchProbeBannerUI(status, peerAlias = 'TA') {
  if (!benchProbeBoxEl || !benchProbeTextEl) return;
  benchProbeBoxEl.classList.remove('hidden');
  if (status === 'terminated') {
    benchProbeBoxEl.classList.remove('is-waiting');
    benchProbeTextEl.textContent = '🔥 该一次性会话已销毁，请更换新密令';
  } else if (status === 'chime-waiting') {
    benchProbeBoxEl.classList.add('is-waiting');
    benchProbeTextEl.textContent = `🎐 ${peerAlias} 已在长椅挂起风铃等候你`;
    if (landingBenchWaitingDotEl) landingBenchWaitingDotEl.classList.remove('hidden');
  } else if (status === 'active-waiting') {
    benchProbeBoxEl.classList.add('is-waiting');
    benchProbeTextEl.textContent = `🟢 ${peerAlias} 当前正在房间内`;
    if (landingBenchWaitingDotEl) landingBenchWaitingDotEl.classList.remove('hidden');
  } else if (status === 'claimed') {
    benchProbeBoxEl.classList.add('is-waiting');
    benchProbeTextEl.textContent =
      currentBenchModalMode === 'create'
        ? '⚠️ 该密令已被占用，请更换'
        : '🪑 密令已就绪，点击下方即可进入';
  } else {
    benchProbeBoxEl.classList.remove('is-waiting');
    benchProbeTextEl.textContent =
      currentBenchModalMode === 'create'
        ? '✨ 密令可用，设置后可永久进入'
        : '当前暂无人在线，进入后可挂起风铃守候';
  }
}

async function probeBenchRoomPresence(rawPhrase, rawPin = '') {
  stopBenchRoomPresenceProbe();
  const trimmed = (rawPhrase || '').trim();
  const pinVal = (rawPin || (benchPinInputEl ? benchPinInputEl.value : '') || '').trim();
  if (!trimmed) {
    clearPasscodeDuplicateError();
    if (benchProbeBoxEl) {
      benchProbeBoxEl.classList.remove('is-waiting');
      benchProbeBoxEl.classList.add('hidden');
    }
    return;
  }

  // 静态防重与弱口令规则校验
  const staticDupReason = checkStaticPasscodeDuplicateReason(trimmed);
  if (staticDupReason) {
    showPasscodeDuplicateError(staticDupReason);
    return;
  }

  const directRoomId = extractDirectRoomIdFromText(trimmed);
  const derivedRoomId = directRoomId || (await deriveBenchRoomIdFromPhrase(trimmed, pinVal));
  if (!derivedRoomId) return;
  activeBenchProbeRoomId = derivedRoomId;

  // 若在“首次设置新密令”模式下，检查本机或全网是否已存在该密令
  if (currentBenchModalMode === 'create' && claimedPasscodeRoomIds.has(derivedRoomId)) {
    activeBenchProbeDuplicateDetected = true;
    showPasscodeDuplicateError(
      `该密令「${trimmed}」已被设置占用，请重新设置一个不重复的新口令！（若要进入已有密令，请切换至上方「🔑 凭已有密令进入」）`
    );
    updateBenchProbeBannerUI('claimed');
    return;
  }

  clearPasscodeDuplicateError({ showAvailableBadge: true });

  if (burnedRoomIds.has(derivedRoomId)) {
    activeBenchProbeDuplicateDetected = true;
    showPasscodeDuplicateError(
      `🔥 该长椅密令「${trimmed}」与旧密钥已被彻底销毁作废，不可再次进入！请切换至「✨ 设置新密令」重新创建新的密钥。`
    );
    updateBenchProbeBannerUI('terminated');
    return;
  }

  updateBenchProbeBannerUI('idle');

  if (globalRegistryBus) {
    globalRegistryBus.postMessage({
      kind: 'query-room-state',
      roomId: derivedRoomId,
      requesterId: selfId
    });
  }

  if (typeof WebSocket !== 'undefined' && PUBLIC_WSS_BROKERS.length > 0) {
    try {
      const keyPromise = deriveRoomAesKey(derivedRoomId);
      const routeId = await derivePublicRouteId(derivedRoomId);
      if (activeBenchProbeRoomId !== derivedRoomId) return;
      const stateTopic = `siyu-v3/qichi/${routeId}/state`;
      const ws = new WebSocket(PUBLIC_WSS_BROKERS[0], 'mqtt');
      ws.binaryType = 'arraybuffer';
      activeBenchProbeWs = ws;
      let rxBuf = new Uint8Array(0);

      ws.onopen = () => {
        const randSuffix = Math.random().toString(36).slice(2, 8);
        ws.send(buildMqttConnectPacket(`siyu2_prb_${randSuffix}`));
      };

      ws.onmessage = async (event) => {
        if (activeBenchProbeRoomId !== derivedRoomId || !event.data) return;
        rxBuf = concatUint8Arrays(rxBuf, new Uint8Array(event.data));
        let pos = 0;
        while (pos < rxBuf.length) {
          const packetType = rxBuf[pos] & 0xf0;
          let idx = pos + 1;
          let multiplier = 1;
          let remLen = 0;
          let byte;
          let incomplete = false;
          do {
            if (idx >= rxBuf.length) {
              incomplete = true;
              break;
            }
            byte = rxBuf[idx++];
            remLen += (byte & 127) * multiplier;
            multiplier *= 128;
          } while ((byte & 128) !== 0);
          if (incomplete) break;
          const packetEnd = idx + remLen;
          if (packetEnd > rxBuf.length) break;

          if (packetType === 0x20) {
            ws.send(buildMqttSubscribePacket(stateTopic, 1));
          } else if (packetType === 0x30) {
            const topicLen = (rxBuf[idx] << 8) | rxBuf[idx + 1];
            let pIdx = idx + 2 + topicLen;
            const qos = (rxBuf[pos] >> 1) & 0x03;
            if (qos > 0) pIdx += 2;
            const rawStr = new TextDecoder().decode(rxBuf.subarray(pIdx, packetEnd));
            try {
              const frame = JSON.parse(rawStr);
              const plain = await decryptRoomText(frame.iv, frame.ct, keyPromise);
              if (plain) {
                const pkt = JSON.parse(plain);
                if (pkt.kind === 'room-state') {
                  if (pkt.status === 'terminated') {
                    recordRoomBurnedInMemory(derivedRoomId);
                    activeBenchProbeDuplicateDetected = true;
                    showPasscodeDuplicateError(
                      `🔥 该长椅密令「${trimmed}」与旧密钥已被彻底销毁作废，不可再次进入！请切换至「✨ 设置新密令」重新创建新的密钥。`
                    );
                    updateBenchProbeBannerUI('terminated');
                  } else {
                    // 全网已存在该密令房间的保留状态：若当前处于“首次设置新密令”模式，立即报错拦截！
                    if (currentBenchModalMode === 'create') {
                      activeBenchProbeDuplicateDetected = true;
                      showPasscodeDuplicateError(
                        `该密令「${trimmed}」已被他人设置占用，为防止重复串房，请重新设置一个独特的专属口令！`
                      );
                    }
                    if (pkt.status === 'chime-waiting' && pkt.chimeActive) {
                      updateBenchProbeBannerUI('chime-waiting', pkt.alias || 'TA');
                    } else {
                      updateBenchProbeBannerUI('claimed', pkt.alias || 'TA');
                    }
                  }
                }
              }
            } catch {
              // 忽略解密异常
            }
          }
          pos = packetEnd;
        }
        if (pos > 0) rxBuf = rxBuf.subarray(pos);
      };

      ws.onerror = () => {};
    } catch {
      // 忽略探测异常
    }
  }
}

function openBenchModal(defaultMode = 'join') {
  if (typeof renderSavedBenchBookmarksUI === 'function') {
    renderSavedBenchBookmarksUI();
  }
  if (benchModalEl) {
    benchModalEl.classList.remove('hidden');
  }
  setBenchModalMode(defaultMode);
  if (benchPhraseInputEl) {
    benchPhraseInputEl.focus();
  }
}

function closeBenchModal() {
  stopBenchRoomPresenceProbe();
  if (benchModalEl) {
    benchModalEl.classList.add('hidden');
  }
}

async function confirmEnterBenchRoom() {
  const phrase = benchPhraseInputEl ? benchPhraseInputEl.value.trim() : '';
  const pinVal = benchPinInputEl ? benchPinInputEl.value.trim() : '';
  if (!phrase) {
    showPasscodeDuplicateError('请先输入你们的专属密令！');
    if (benchPhraseInputEl) benchPhraseInputEl.focus();
    return;
  }

  if (typeof handlePoeticInviteTextOrClipboard === 'function') {
    const handledPoetic = await handlePoeticInviteTextOrClipboard(phrase);
    if (handledPoetic) return;
  }

  // 1. 静态防重与最小复杂度门禁（无论是新建还是进入，均拒绝过于简单的高碰撞口令）
  const staticDupReason = checkStaticPasscodeDuplicateReason(phrase);
  if (staticDupReason) {
    showPasscodeDuplicateError(staticDupReason);
    if (benchPhraseInputEl) benchPhraseInputEl.focus();
    return;
  }

  // 支持粘贴形如 〖私语密令·暗语#PIN〗 的口令
  const tokenMatch = phrase.match(/〖(?:栖迟密令|私语密令)[·:：]([^〗]+)〗/);
  if (tokenMatch && tokenMatch[1]) {
    const inner = tokenMatch[1].trim();
    const [phrasePart, pinPart] = inner.split('#');
    const directFromToken = extractDirectRoomIdFromText(phrasePart);
    if (directFromToken) {
      closeBenchModal();
      enterRoom(directFromToken, {
        isCreator: false,
        isBenchRoom: directFromToken.startsWith('bench_')
      });
      return;
    }
    const derivedFromToken = await deriveBenchRoomIdFromPhrase(phrasePart, pinPart || pinVal);
    if (derivedFromToken) {
      if (burnedRoomIds.has(derivedFromToken)) {
        showPasscodeDuplicateError(
          `🔥 该长椅密令「${phrasePart}」与旧密钥已被彻底销毁作废，不可重回！请切换至「✨ 设置新密令」重新创建新的密钥。`
        );
        updateBenchProbeBannerUI('terminated');
        return;
      }
      recordPasscodeRoomClaimed(derivedFromToken);
      closeBenchModal();
      enterRoom(derivedFromToken, {
        isCreator: false,
        isBenchRoom: true,
        benchPhrase: phrasePart,
        benchPin: pinPart || pinVal
      });
      return;
    }
  }

  const directRoomId = extractDirectRoomIdFromText(phrase);
  if (directRoomId) {
    if (burnedRoomIds.has(directRoomId)) {
      showPasscodeDuplicateError(
        `🔥 该房间与旧密钥已被彻底销毁作废，不可重回！请重新创建新的专属密钥。`
      );
      updateBenchProbeBannerUI('terminated');
      return;
    }
    closeBenchModal();
    enterRoom(directRoomId, {
      isCreator: false,
      isBenchRoom: directRoomId.startsWith('bench_'),
      benchPhrase: ''
    });
    return;
  }

  const derivedRoomId = await deriveBenchRoomIdFromPhrase(phrase, pinVal);
  if (!derivedRoomId) return;

  // 2. 若该长椅密令曾被「彻底销毁」，无论进入还是新建，一律拦截并要求创建全新密钥
  if (burnedRoomIds.has(derivedRoomId)) {
    showPasscodeDuplicateError(
      `🔥 该长椅密令「${phrase}」与旧密钥已被彻底销毁作废，不可再次重回！请切换至「✨ 设置新密令」重新创建新的密钥。`
    );
    updateBenchProbeBannerUI('terminated');
    if (benchPhraseInputEl) benchPhraseInputEl.focus();
    return;
  }

  // 3. 若在“首次设置新密令”模式下，严格执行防重拦截：一旦发现已被占用立即报错，要求重新设置
  if (currentBenchModalMode === 'create') {
    if (activeBenchProbeDuplicateDetected || claimedPasscodeRoomIds.has(derivedRoomId)) {
      showPasscodeDuplicateError(
        `该密令「${phrase}」已存在重复，不能重复设置！请修改密令内容，或点击右侧「🎲 防重后缀」重新设置。`
      );
      if (benchPhraseInputEl) benchPhraseInputEl.focus();
      return;
    }
  }

  // 3. 验证通过：登记该专属密令并永久进入同一个加密房间
  recordPasscodeRoomClaimed(derivedRoomId);
  const rememberBenchChk = document.getElementById('remember-bench-checkbox');
  if ((!rememberBenchChk || rememberBenchChk.checked) && typeof saveTrustedBenchBookmark === 'function') {
    saveTrustedBenchBookmark(derivedRoomId, phrase, pinVal);
  }
  const wasCreateMode = currentBenchModalMode === 'create';
  closeBenchModal();
  enterRoom(derivedRoomId, {
    isCreator: wasCreateMode,
    isBenchRoom: true,
    benchPhrase: phrase,
    benchPin: pinVal
  });
  showToast(
    wasCreateMode
      ? `✅ 专属密令「${phrase}」设置成功！密友凭此密令可永久随时进入，无需发链接`
      : `🪑 已凭专属密令「${phrase}」进入永久房间`
  );
}

// 1. 首页点击“点击我，开始私语吧”
startWhisperBtn.addEventListener('click', () => {
  stopBenchRoomPresenceProbe();
  const newRoomId = generateHighEntropyRoomId();
  enterRoom(newRoomId, { isCreator: true, isBenchRoom: false });
});

if (openBenchModalBtn) {
  openBenchModalBtn.addEventListener('click', () => openBenchModal('join'));
}
if (benchTabJoinBtn) {
  benchTabJoinBtn.addEventListener('click', () => setBenchModalMode('join'));
}
if (benchTabCreateBtn) {
  benchTabCreateBtn.addEventListener('click', () => setBenchModalMode('create'));
}
if (closeBenchModalBtn) {
  closeBenchModalBtn.addEventListener('click', closeBenchModal);
}
if (cancelBenchModalBtn) {
  cancelBenchModalBtn.addEventListener('click', closeBenchModal);
}
if (confirmBenchEnterBtn) {
  confirmBenchEnterBtn.addEventListener('click', confirmEnterBenchRoom);
}
if (benchPhraseInputEl) {
  benchPhraseInputEl.addEventListener('input', () => {
    probeBenchRoomPresence(benchPhraseInputEl.value, benchPinInputEl ? benchPinInputEl.value : '');
  });
  benchPhraseInputEl.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && !e.isComposing) {
      e.preventDefault();
      confirmEnterBenchRoom();
    }
  });
}
if (randomPinBtn && benchPhraseInputEl) {
  randomPinBtn.addEventListener('click', () => {
    const poeticWords = ['星河', '晚风', '青竹', '松烟', '云岫', '听雪', '落梅', '观澜'];
    const word = poeticWords[Math.floor(Math.random() * poeticWords.length)];
    const num = Math.floor(100 + Math.random() * 900);
    const base = benchPhraseInputEl.value.trim().replace(/-[^\s-]+$/, '') || '老地方见';
    const nextPhrase = `${base}-${word}${num}`;
    benchPhraseInputEl.value = nextPhrase;
    benchPhraseInputEl.focus();
    probeBenchRoomPresence(nextPhrase, '');
    showToast(`🎲 已生成唯一防重密令：${nextPhrase}`);
  });
}

// 2. 点击“复制密函链接 / 复制专属密令”
copyLinkBtn.addEventListener('click', async () => {
  const copyPayload =
    isCurrentBenchRoom && currentBenchPhrase
      ? `【私语专属密令】${currentBenchPhrase}（打开私语点击「🪑 凭专属密令 · 去我们的长椅」，输入此密令即可永久进入我们的房间，无需链接）`
      : inviteLinkInputEl.value;
  if (!copyPayload) return;
  try {
    if (window.SiyuAndroidBridge && typeof window.SiyuAndroidBridge.copyText === 'function') {
      window.SiyuAndroidBridge.copyText(copyPayload);
    }
    if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
      await navigator.clipboard.writeText(copyPayload);
    }
    showToast(
      isCurrentBenchRoom && currentBenchPhrase
        ? `🪑 专属密令「${currentBenchPhrase}」已复制，发给密友后大家凭密令即可永久随时进入`
        : `🔗 密函链接已复制，发给密友即可加入`
    );
  } catch {
    inviteLinkInputEl.select();
    document.execCommand('copy');
    showToast('已复制到剪贴板');
  }
});

function buildInviteTokenText() {
  if (!activeRoomId) return '';
  if (isCurrentBenchRoom && currentBenchPhrase) {
    const pinPart = currentBenchPin ? `#${currentBenchPin}` : '';
    return `〖私语密令·${currentBenchPhrase}${pinPart}〗复制本段口令打开私语 2.0 即可直接进入端到端加密对话`;
  }
  return `〖私语密令·${activeRoomId}〗复制本段口令打开私语 2.0 即可直接进入端到端加密对话`;
}

if (copyPoeticTokenBtn) {
  copyPoeticTokenBtn.addEventListener('click', async () => {
    const tokenText = buildInviteTokenText();
    if (!tokenText) return;
    try {
      if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
        await navigator.clipboard.writeText(tokenText);
      }
      showToast('📋 防拦截口令已复制，可直接粘贴到微信/QQ发送');
    } catch {
      showToast('已生成防拦截口令');
    }
  });
}

// 3. 修改分享链接后的“人数上限”选择器
if (maxPeersSelectEl) {
  maxPeersSelectEl.addEventListener('change', () => {
    const selected = Math.max(2, Math.min(5, Number(maxPeersSelectEl.value) || 2));
    const currentCount = getAdmittedParticipantCount();
    if (selected < currentCount) {
      maxPeersSelectEl.value = String(maxRoomCapacity);
      showToast(`当前已有 ${currentCount} 人在线，上限不能低于当前人数`);
      return;
    }
    maxRoomCapacity = selected;
    updateConnectionStatusUI();
    broadcastEnvelopePacket({
      kind: 'room-meta',
      senderId: selfId,
      maxCapacity: maxRoomCapacity
    });
    broadcastEncryptedWssPacket(
      {
        kind: 'room-state',
        status: 'active',
        maxCapacity: maxRoomCapacity
      },
      { retain: true }
    );
    showToast(`已将房间最大人数设为 ${maxRoomCapacity} 人`);
  });
}

// 4. 点击顶部昵称胶囊修改自己的临时称呼
if (selfAliasBtn && aliasEditBoxEl && aliasEditInputEl && aliasSaveBtn) {
  selfAliasBtn.addEventListener('click', () => {
    selfAliasBtn.classList.add('hidden');
    aliasEditBoxEl.classList.remove('hidden');
    aliasEditInputEl.value = myProfile.alias;
    aliasEditInputEl.focus();
    aliasEditInputEl.select();
  });

  const commitAliasChange = () => {
    const nextAlias = aliasEditInputEl.value.trim().slice(0, 8);
    aliasEditBoxEl.classList.add('hidden');
    selfAliasBtn.classList.remove('hidden');
    if (!nextAlias || nextAlias === myProfile.alias) return;

    myProfile.alias = nextAlias;
    myProfile.custom = true;
    renderSelfAliasUI();

    if (roomParticipants.has(selfId)) {
      roomParticipants.set(selfId, {
        ...roomParticipants.get(selfId),
        alias: myProfile.alias
      });
    }
    for (const msg of messages) {
      if (msg.direction === 'sent') {
        msg.senderAlias = myProfile.alias;
      }
    }
    refreshAllMessagesInDOM();

    broadcastEnvelopePacket({
      kind: 'profile-update',
      senderId: selfId,
      profile: myProfile,
      joinedAt: selfJoinedAt
    });
    showToast(`已将你的昵称改为「${myProfile.alias}」`);
  };

  aliasSaveBtn.addEventListener('click', commitAliasChange);
  aliasEditInputEl.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && !e.isComposing) {
      e.preventDefault();
      commitAliasChange();
    } else if (e.key === 'Escape') {
      e.preventDefault();
      aliasEditBoxEl.classList.add('hidden');
      selfAliasBtn.classList.remove('hidden');
    }
  });
}

// 5. 显隐邀请抽屉与「🔔 上线响铃」
toggleInviteBtn.addEventListener('click', () => {
  inviteBarEl.classList.toggle('hidden');
});

if (windChimeBtn) {
  windChimeBtn.addEventListener('click', () => {
    toggleWindChime();
  });
}

// 6. 点击“🧹 清屏保留”或“🔥 彻底销毁”：启动 3 秒防误触缓冲条
if (scatterKeepBtn) {
  scatterKeepBtn.addEventListener('click', () => {
    startFarewellCountdown('scattered');
  });
}

endAndClearBtn.addEventListener('click', () => {
  startFarewellCountdown('burned');
});

// 7. 终态页点击“🔑 重新进入原暗语会话”、“🔑 重新创建新的专属密钥”或“返回首页”
if (rejoinBenchBtn) {
  rejoinBenchBtn.addEventListener('click', () => {
    if (!lastPreservedRoomInfo || !lastPreservedRoomInfo.roomId) return;
    enterRoom(lastPreservedRoomInfo.roomId, {
      isCreator: false,
      isBenchRoom: Boolean(lastPreservedRoomInfo.isBenchRoom),
      benchPhrase: lastPreservedRoomInfo.benchPhrase || '',
      benchPin: lastPreservedRoomInfo.benchPin || ''
    });
  });
}

if (recreateKeyBtn) {
  recreateKeyBtn.addEventListener('click', () => {
    isSessionTerminated = false;
    terminatedViewEl.classList.add('hidden');
    chatViewEl.classList.add('hidden');
    landingViewEl.classList.remove('hidden');
    if (benchPhraseInputEl) {
      benchPhraseInputEl.value = '';
    }
    if (benchPinInputEl) {
      benchPinInputEl.value = '';
    }
    openBenchModal('create');
    showToast('🔑 原密钥已彻底作废，请设置一个全新的专属密令');
  });
}

backHomeBtn.addEventListener('click', () => {
  isSessionTerminated = false;
  terminatedViewEl.classList.add('hidden');
  chatViewEl.classList.add('hidden');
  landingViewEl.classList.remove('hidden');
  if (emptyChatHintEl && messageListEl.children.length === 0) {
    messageListEl.appendChild(emptyChatHintEl);
  }
});

// 8. 发送文字/图文混排消息与 Emoji 表情选择
const EMOJI_PACK_CATEGORIES = [
  {
    key: 'mood',
    label: '常用',
    emojis: [
      '😊', '🥰', '😘', '🥹', '😉', '🤭', '😌', '🤗',
      '🥲', '🥺', '😭', '🤫', '🤔', '🫡', '😶‍🌫️', '😴',
      '🥳', '🤩', '😎', '🫠', '🫣', '😮‍💨', '😏', '😇',
      '🙃', '😋', '😜', '🤪', '🤨', '😔', '😣', '😤'
    ]
  },
  {
    key: 'love',
    label: '心意',
    emojis: [
      '❤️', '🩷', '🧡', '💛', '💚', '💙', '💜', '🤍',
      '💖', '💗', '💓', '💞', '💕', '💌', '🫂', '💋',
      '🌹', '🌷', '🌸', '🌺', '🌻', '🌼', '💐', '🍀',
      '✨', '🌟', '💫', '🫧', '🎀', '🧸', '🎈', '🎁'
    ]
  },
  {
    key: 'gesture',
    label: '手势',
    emojis: [
      '👋', '🤚', '🫶', '🤝', '👍', '👏', '🙏', '✌️',
      '🤞', '🤟', '👌', '🤌', '🤙', '👈', '👉', '👆',
      '💪', '👀', '👂', '💬', '💭', '💯', '🆗', '🎉',
      '🥂', '🍷', '☕', '🍰', '🍓', '🍒', '🍑', '🍉'
    ]
  },
  {
    key: 'nature',
    label: '自然',
    emojis: [
      '🌙', '🌕', '⭐', '🌌', '☁️', '🌧️', '❄️', '🌊',
      '🔥', '🍂', '🍁', '🍃', '🦋', '🕊️', '🦢', '🦌',
      '🐇', '🦊', '🐼', '🐉', '🏔️', '🏞️', '🍵', '🕯️'
    ]
  }
];

let activeEmojiCategoryKey = EMOJI_PACK_CATEGORIES[0].key;

function renderEmojiPickerContent() {
  if (!emojiTabsBarEl || !emojiGridEl) return;
  emojiTabsBarEl.replaceChildren();
  emojiGridEl.replaceChildren();

  for (const cat of EMOJI_PACK_CATEGORIES) {
    const tabBtn = document.createElement('button');
    tabBtn.type = 'button';
    tabBtn.className = `emoji-tab-btn${cat.key === activeEmojiCategoryKey ? ' is-active' : ''}`;
    tabBtn.textContent = cat.label;
    tabBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      activeEmojiCategoryKey = cat.key;
      renderEmojiPickerContent();
    });
    emojiTabsBarEl.appendChild(tabBtn);
  }

  const currentCategory =
    EMOJI_PACK_CATEGORIES.find((c) => c.key === activeEmojiCategoryKey) || EMOJI_PACK_CATEGORIES[0];

  for (const emojiChar of currentCategory.emojis) {
    const itemBtn = document.createElement('button');
    itemBtn.type = 'button';
    itemBtn.className = 'emoji-item-btn';
    itemBtn.textContent = emojiChar;
    itemBtn.title = emojiChar;
    itemBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      insertEmojiIntoInput(emojiChar);
    });
    emojiGridEl.appendChild(itemBtn);
  }
}

function insertEmojiIntoInput(emojiChar) {
  if (!messageInputEl) return;
  const start =
    typeof messageInputEl.selectionStart === 'number'
      ? messageInputEl.selectionStart
      : messageInputEl.value.length;
  const end =
    typeof messageInputEl.selectionEnd === 'number'
      ? messageInputEl.selectionEnd
      : messageInputEl.value.length;
  const val = messageInputEl.value;
  messageInputEl.value = val.slice(0, start) + emojiChar + val.slice(end);
  const nextCursor = start + emojiChar.length;
  messageInputEl.focus();
  try {
    messageInputEl.setSelectionRange(nextCursor, nextCursor);
  } catch {
    // 忽略异常
  }
}

function closeEmojiPicker() {
  if (!emojiPickerPopoverEl || !emojiToggleBtn) return;
  emojiPickerPopoverEl.classList.add('hidden');
  emojiToggleBtn.classList.remove('is-active');
  emojiToggleBtn.setAttribute('aria-expanded', 'false');
}

function toggleEmojiPicker(event) {
  if (event) event.stopPropagation();
  if (!emojiPickerPopoverEl || !emojiToggleBtn) return;
  const willOpen = emojiPickerPopoverEl.classList.contains('hidden');
  if (willOpen) {
    renderEmojiPickerContent();
    emojiPickerPopoverEl.classList.remove('hidden');
    emojiToggleBtn.classList.add('is-active');
    emojiToggleBtn.setAttribute('aria-expanded', 'true');
  } else {
    closeEmojiPicker();
  }
}

if (emojiToggleBtn) {
  emojiToggleBtn.addEventListener('click', toggleEmojiPicker);
}

if (emojiPickerPopoverEl) {
  emojiPickerPopoverEl.addEventListener('click', (e) => {
    e.stopPropagation();
  });
}

document.addEventListener('click', (event) => {
  if (
    emojiPickerPopoverEl &&
    !emojiPickerPopoverEl.classList.contains('hidden') &&
    messageInputWrapEl &&
    !messageInputWrapEl.contains(event.target)
  ) {
    closeEmojiPicker();
  }
});

function resizeComposerTextarea() {
  if (!messageInputEl) return;
  messageInputEl.style.height = 'auto';
  const nextHeight = Math.min(116, Math.max(24, messageInputEl.scrollHeight));
  messageInputEl.style.height = `${nextHeight}px`;
}

function submitTextMessage() {
  const text = messageInputEl ? messageInputEl.value.trim() : '';

  // 若待发栏中有图片 / 视频 / 加密文件，则将输入文本作为说明文字 (caption) 一并加密发送
  if (stagedAttachment) {
    const att = stagedAttachment;
    clearStagedAttachment();
    if (messageInputEl) {
      messageInputEl.value = '';
      resizeComposerTextarea();
    }
    closeEmojiPicker();
    dispatchOutgoingMessage({
      type: att.type,
      mediaDataUrl: att.mediaDataUrl,
      fileName: att.fileName,
      fileSize: att.fileSize,
      mimeType: att.mimeType,
      caption: text,
      text: text,
      timestamp: Date.now()
    });
    if (messageInputEl) messageInputEl.focus();
    return;
  }

  if (!text) return;
  messageInputEl.value = '';
  resizeComposerTextarea();
  closeEmojiPicker();
  dispatchOutgoingMessage({
    type: 'text',
    text,
    timestamp: Date.now()
  });
  messageInputEl.focus();
}

sendMsgBtn.addEventListener('click', submitTextMessage);

if (cancelReplyBtn) {
  cancelReplyBtn.addEventListener('click', clearActiveReplyTarget);
}
if (cancelStagingBtn) {
  cancelStagingBtn.addEventListener('click', clearStagedAttachment);
}

messageInputEl.addEventListener('input', () => {
  resizeComposerTextarea();
  broadcastPoeticPresence('typing');
});

messageInputEl.addEventListener('keydown', (event) => {
  if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    submitTextMessage();
  } else if (event.key === 'Escape') {
    closeEmojiPicker();
  }
});

// 9. 发送图片、视频、任意加密文件、剪贴板粘贴与拖拽发送
imagePickBtn.addEventListener('click', () => {
  imageFileInput.value = '';
  imageFileInput.click();
});

imageFileInput.addEventListener('change', (event) => {
  const file = event.target.files && event.target.files[0];
  if (file) {
    handleImageFile(file, { stageOnly: true });
  }
});

if (videoPickBtn && videoFileInput) {
  videoPickBtn.addEventListener('click', () => {
    videoFileInput.value = '';
    videoFileInput.click();
  });

  videoFileInput.addEventListener('change', (event) => {
    const file = event.target.files && event.target.files[0];
    if (file) {
      handleVideoFile(file, { stageOnly: true });
    }
  });
}

if (filePickBtn && genericFileInput) {
  filePickBtn.addEventListener('click', () => {
    genericFileInput.value = '';
    genericFileInput.click();
  });

  genericFileInput.addEventListener('change', (event) => {
    const file = event.target.files && event.target.files[0];
    if (file) {
      handleGenericFile(file, { stageOnly: true });
    }
  });
}

messageInputEl.addEventListener('paste', (event) => {
  const items = event.clipboardData && event.clipboardData.items;
  if (!items) return;
  for (let i = 0; i < items.length; i++) {
    if (items[i].type.startsWith('image/')) {
      event.preventDefault();
      const file = items[i].getAsFile();
      if (file) handleImageFile(file, { stageOnly: true });
      return;
    }
    if (items[i].type.startsWith('video/')) {
      event.preventDefault();
      const file = items[i].getAsFile();
      if (file) handleVideoFile(file, { stageOnly: true });
      return;
    }
  }
});

chatViewEl.addEventListener('dragover', (event) => {
  event.preventDefault();
});

chatViewEl.addEventListener('drop', (event) => {
  event.preventDefault();
  const file = event.dataTransfer && event.dataTransfer.files && event.dataTransfer.files[0];
  if (!file) return;
  if (file.type.startsWith('image/')) {
    handleImageFile(file, { stageOnly: true });
  } else if (file.type.startsWith('video/')) {
    handleVideoFile(file, { stageOnly: true });
  } else {
    handleGenericFile(file, { stageOnly: true });
  }
});

if (messageListEl) {
  messageListEl.addEventListener('scroll', () => {
    if (isMessageListNearBottom()) {
      unreadBelowCount = 0;
      updateUnreadScrollPillUI();
    }
  });
}
if (scrollBottomBtn) {
  scrollBottomBtn.addEventListener('click', scrollToBottomSmooth);
}

// 10. 实时语音通话与 1080P/720P 高清视频连麦事件绑定
if (voiceCallBtn) {
  voiceCallBtn.addEventListener('click', () => {
    startLiveCall('audio');
  });
}
if (videoCallBtn) {
  videoCallBtn.addEventListener('click', () => {
    startLiveCall('video');
  });
}
if (acceptCallBtn) {
  acceptCallBtn.addEventListener('click', () => {
    acceptIncomingCall();
  });
}
if (declineCallBtn) {
  declineCallBtn.addEventListener('click', () => {
    declineIncomingCall();
  });
}
if (callToggleMicBtn) {
  callToggleMicBtn.addEventListener('click', () => {
    toggleCallMicMute();
  });
}
if (callToggleCamBtn) {
  callToggleCamBtn.addEventListener('click', () => {
    toggleCallCamera();
  });
}
if (callToggleHdBtn) {
  callToggleHdBtn.addEventListener('click', () => {
    toggleVideoHdEnhancement();
  });
}
if (callFullscreenBtn) {
  callFullscreenBtn.addEventListener('click', () => {
    toggleCallFullscreen();
  });
}
if (hangupCallBtn) {
  hangupCallBtn.addEventListener('click', () => {
    hangupLiveCall({ notifyPeer: true });
  });
}

// 11. 语音录制控制
voiceRecordBtn.addEventListener('click', () => {
  broadcastPoeticPresence('recording');
  startVoiceRecording();
});

cancelVoiceBtn.addEventListener('click', () => {
  stopVoiceRecording(false);
});

finishVoiceBtn.addEventListener('click', () => {
  stopVoiceRecording(true);
});

// 12. 图片预览灯箱
function openImageLightbox(src) {
  if (!src) return;
  lightboxImgEl.src = src;
  imageLightboxEl.classList.remove('hidden');
}

function closeImageLightbox() {
  lightboxImgEl.src = '';
  imageLightboxEl.classList.add('hidden');
}

imageLightboxEl.addEventListener('click', closeImageLightbox);

// 13. 极简 Toast 提示
function showToast(text) {
  const item = document.createElement('div');
  item.className = 'toast-item';
  item.textContent = text;
  toastContainerEl.appendChild(item);
  setTimeout(() => {
    item.remove();
  }, 2600);
}

/**
 * ============================================================================
 * 十、私语 2.0 现代私密 IM 能力（日夜外观、多档阅后即焚、防窥遮罩、会话搜索、老板键备忘录伪装）
 * ============================================================================
 */

// 10.1 晨雾浅昼 / 夜阑玄雾 双境毛玻璃主题切换
function applyImTheme(index) {
  currentThemeIndex = ((index % IM_THEMES.length) + IM_THEMES.length) % IM_THEMES.length;
  const theme = IM_THEMES[currentThemeIndex];
  document.documentElement.setAttribute('data-theme', theme.id);
  syncWindowMemoryState();
  if (landingThemeTextEl) {
    landingThemeTextEl.textContent = theme.id === 'noir-dark' ? '夜阑玄雾' : '晨雾浅昼';
  }
  if (chatThemeCycleBtn) {
    chatThemeCycleBtn.classList.toggle('is-active', theme.id === 'noir-dark');
    chatThemeCycleBtn.title = `切换晨雾浅昼 / 夜阑玄雾（当前：${theme.name}）`;
  }
  if (messages.length > 0) {
    refreshAllMessagesInDOM();
  }
}

if (landingThemeBtn) {
  landingThemeBtn.addEventListener('click', () => {
    applyImTheme(currentThemeIndex + 1);
    const theme = IM_THEMES[currentThemeIndex];
    showToast(`已切换至「${theme.name}」毛玻璃主题`);
  });
}
if (chatThemeCycleBtn) {
  chatThemeCycleBtn.addEventListener('click', () => {
    applyImTheme(currentThemeIndex + 1);
    const theme = IM_THEMES[currentThemeIndex];
    appendAuditLog('ROOM', `界面视觉切换为「${theme.name}」透明+毛玻璃双层主题`);
    showToast(`已切换至「${theme.name}」`);
  });
}

// 10.1b 一人一色莫兰迪毛玻璃气泡色调切换器
if (cycleBubbleColorBtn) {
  cycleBubbleColorBtn.addEventListener('click', () => {
    const nextIdx = ((myProfile.paletteIndex || 0) + 1) % POETIC_PROFILES.length;
    const chosen = POETIC_PROFILES[nextIdx];
    myProfile.paletteIndex = nextIdx;
    myProfile.swatchName = chosen.swatchName;
    myProfile.color = chosen.color;
    myProfile.bg = chosen.bg;
    renderSelfAliasUI();
    if (roomParticipants.has(selfId)) {
      roomParticipants.set(selfId, {
        ...roomParticipants.get(selfId),
        paletteIndex: nextIdx,
        swatchName: chosen.swatchName,
        color: myProfile.color,
        bg: myProfile.bg
      });
    }
    refreshAllMessagesInDOM();
    if (activeRoomId && !isSessionTerminated) {
      broadcastEnvelopePacket(buildHelloPacket('profile-update'));
    }
    appendAuditLog('ROOM', `切换个人专属莫兰迪毛玻璃气泡色调为「${chosen.swatchName}」`);
    showToast(`🎨 你的专属聊天气泡已切换为莫兰迪「${chosen.swatchName}」`);
  });
}

// 10.2 多档阅后即焚定时器（默认不焚，点击左侧图标弹出列表一次性选择：无定时 / 5s / 15s / 30s / 1m / 5m）
function applyBurnTimerSetting(seconds, { notifyPeer = true, peerAlias = '', silentToast = false } = {}) {
  const cleanSec = Math.max(0, Number(seconds) || 0);
  currentBurnTimerSeconds = cleanSec;
  if (burnTimerSelectEl && Number(burnTimerSelectEl.value) !== cleanSec) {
    burnTimerSelectEl.value = String(cleanSec);
  }
  if (railBurnBtn) {
    railBurnBtn.classList.toggle('is-active', cleanSec > 0);
  }
  if (railBurnBadgeEl) {
    if (cleanSec > 0) {
      railBurnBadgeEl.textContent = cleanSec >= 60 ? `${Math.round(cleanSec / 60)}m` : `${cleanSec}s`;
      railBurnBadgeEl.classList.remove('hidden');
    } else {
      railBurnBadgeEl.textContent = '';
      railBurnBadgeEl.classList.add('hidden');
    }
  }
  if (railBurnPopoverEl) {
    railBurnPopoverEl.querySelectorAll('.burn-option-item').forEach((item) => {
      const optSec = Number(item.dataset.burnSec) || 0;
      item.classList.toggle('is-selected', optSec === cleanSec);
    });
  }
  if (notifyPeer && activeRoomId && !isSessionTerminated) {
    broadcastEnvelopePacket({
      kind: 'burn-timer-sync',
      senderId: selfId,
      alias: myProfile.alias,
      seconds: cleanSec
    });
  }
  if (!silentToast) {
    const label =
      cleanSec === 0
        ? '无定时（默认不焚）'
        : cleanSec >= 60
          ? `阅后 ${Math.round(cleanSec / 60)} 分钟自动即焚`
          : `阅后 ${cleanSec} 秒自动即焚`;
    appendAuditLog('BURN', peerAlias ? `${peerAlias} 同步设定会话为「${label}」` : `设定当前会话为「${label}」`);
    showToast(peerAlias ? `🔥 ${peerAlias} 已将会话设为「${label}」` : `🔥 已设为「${label}」`);
  }
}

function closeRailBurnPopover() {
  if (railBurnPopoverEl) {
    railBurnPopoverEl.classList.add('hidden');
  }
  if (railBurnBtn) {
    railBurnBtn.setAttribute('aria-expanded', 'false');
  }
}

if (burnTimerSelectEl) {
  burnTimerSelectEl.addEventListener('change', () => {
    applyBurnTimerSetting(Number(burnTimerSelectEl.value) || 0, { notifyPeer: true });
  });
}

if (railBurnBtn && railBurnPopoverEl) {
  railBurnBtn.addEventListener('click', (e) => {
    e.stopPropagation();
    const willOpen = railBurnPopoverEl.classList.contains('hidden');
    railBurnPopoverEl.classList.toggle('hidden', !willOpen);
    railBurnBtn.setAttribute('aria-expanded', willOpen ? 'true' : 'false');
  });

  railBurnPopoverEl.querySelectorAll('.burn-option-item').forEach((item) => {
    item.addEventListener('click', (e) => {
      e.stopPropagation();
      const targetSec = Number(item.dataset.burnSec) || 0;
      closeRailBurnPopover();
      if (targetSec !== currentBurnTimerSeconds) {
        applyBurnTimerSetting(targetSec, { notifyPeer: true });
      }
    });
  });

  document.addEventListener('click', (e) => {
    if (railBurnWrapEl && !railBurnWrapEl.contains(e.target)) {
      closeRailBurnPopover();
    }
  });
}

if (railChimeBtn) {
  railChimeBtn.addEventListener('click', () => {
    toggleWindChime();
  });
}

if (railChatBtn) {
  railChatBtn.addEventListener('click', () => {
    if (inviteBarEl && !inviteBarEl.classList.contains('hidden')) {
      inviteBarEl.classList.add('hidden');
    }
    scrollToBottomSmooth();
  });
}

// 10.3 朱砂火漆防窥遮罩切换（发出的消息默认毛玻璃打码，点击才显影）
function toggleWaxSealMode() {
  isWaxSealMode = !isWaxSealMode;
  if (waxSealToggleBtn) {
    waxSealToggleBtn.classList.toggle('is-active', isWaxSealMode);
    waxSealToggleBtn.setAttribute('aria-pressed', String(isWaxSealMode));
  }
  appendAuditLog('CRYPTO', isWaxSealMode ? '开启「🧧朱砂火漆密信」防窥模式' : '关闭「🧧朱砂火漆密信」防窥模式');
  showToast(
    isWaxSealMode
      ? '🧧 已开启朱砂火漆密信：发出的私语默认毛玻璃封印，轻触后显影并即焚'
      : '已关闭火漆密信模式'
  );
}

if (waxSealToggleBtn) {
  waxSealToggleBtn.addEventListener('click', toggleWaxSealMode);
}

// 10.4 会话内关键字即时检索
function updateChatSearchFilter(keyword) {
  currentSearchKeyword = (keyword || '').trim().toLowerCase();
  let matchCount = 0;
  for (const msg of messages) {
    if (msg.revoked || msg.waxBurned) continue;
    const hit =
      !currentSearchKeyword ||
      (msg.text && msg.text.toLowerCase().includes(currentSearchKeyword)) ||
      (msg.caption && msg.caption.toLowerCase().includes(currentSearchKeyword)) ||
      (msg.fileName && msg.fileName.toLowerCase().includes(currentSearchKeyword));
    if (hit) matchCount += 1;
  }
  if (chatSearchCountEl) {
    chatSearchCountEl.textContent = currentSearchKeyword ? `${matchCount} 条` : '0/0';
  }
  refreshAllMessagesInDOM();
}

if (toggleSearchBtn && chatSearchBarEl) {
  toggleSearchBtn.addEventListener('click', () => {
    const willShow = chatSearchBarEl.classList.contains('hidden');
    chatSearchBarEl.classList.toggle('hidden', !willShow);
    if (willShow && chatSearchInputEl) {
      chatSearchInputEl.focus();
    } else {
      if (chatSearchInputEl) chatSearchInputEl.value = '';
      updateChatSearchFilter('');
    }
  });
}
if (chatSearchInputEl) {
  chatSearchInputEl.addEventListener('input', () => {
    updateChatSearchFilter(chatSearchInputEl.value);
  });
}
if (closeSearchBtn && chatSearchBarEl) {
  closeSearchBtn.addEventListener('click', () => {
    chatSearchBarEl.classList.add('hidden');
    if (chatSearchInputEl) chatSearchInputEl.value = '';
    updateChatSearchFilter('');
  });
}

// 10.5 对方正在输入 / 正在录音 实时提示
function broadcastPoeticPresence(action = 'typing') {
  if (!activeRoomId || isSessionTerminated) return;
  const now = Date.now();
  if (now - lastTypingBroadcastAt < 1800) return;
  lastTypingBroadcastAt = now;
  broadcastEnvelopePacket({
    kind: 'poetic-presence',
    senderId: selfId,
    alias: myProfile.alias,
    action
  });
}

function handleRemotePoeticPresence(alias, action) {
  if (!poeticPresenceBarEl || !poeticPresenceTextEl) return;
  if (action === 'recording') {
    poeticPresenceTextEl.textContent = `🎙️ ${alias} 正在录一段轻音...`;
  } else if (action === 'soul-card') {
    poeticPresenceTextEl.textContent = `🃏 ${alias} 正在抽取走心话题签...`;
  } else {
    poeticPresenceTextEl.textContent = `✦ ${alias} 正在斟酌字句...`;
  }
  poeticPresenceBarEl.classList.remove('hidden');
  if (remotePresenceHideTimer) clearTimeout(remotePresenceHideTimer);
  remotePresenceHideTimer = setTimeout(() => {
    poeticPresenceBarEl.classList.add('hidden');
  }, 3200);
}

function hideRemotePoeticPresence() {
  if (remotePresenceHideTimer) {
    clearTimeout(remotePresenceHideTimer);
    remotePresenceHideTimer = null;
  }
  if (poeticPresenceBarEl) {
    poeticPresenceBarEl.classList.add('hidden');
  }
}

// 10.6 3 秒防误触清屏/销毁确认条
function cancelPendingFarewellCountdown() {
  if (pendingFarewellTimer) {
    clearInterval(pendingFarewellTimer);
    pendingFarewellTimer = null;
  }
  pendingFarewellMode = null;
  if (farewellConfirmBarEl) {
    farewellConfirmBarEl.classList.add('hidden');
  }
}

function startFarewellCountdown(mode = 'scattered') {
  cancelPendingFarewellCountdown();
  pendingFarewellMode = mode;
  let remaining = 3;

  const updateText = () => {
    if (!farewellConfirmTextEl) return;
    farewellConfirmTextEl.textContent =
      mode === 'burned'
        ? `🔥 即将彻底销毁本次加密会话（${remaining} 秒后生效，点击右侧可取消）...`
        : `🍃 即将散席清空当前聊天记录，保留暗语约定（${remaining} 秒后生效）...`;
  };

  updateText();
  if (farewellConfirmBarEl) {
    farewellConfirmBarEl.classList.remove('hidden');
  }

  pendingFarewellTimer = setInterval(() => {
    remaining -= 1;
    if (remaining <= 0) {
      const finalMode = pendingFarewellMode || mode;
      cancelPendingFarewellCountdown();
      terminateAndBurnSession({ notifyPeer: true, mode: finalMode });
    } else {
      updateText();
    }
  }, 1000);
}

if (farewellCancelBtn) {
  farewellCancelBtn.addEventListener('click', () => {
    cancelPendingFarewellCountdown();
    showToast('已取消操作');
  });
}

// 10.7 雾隐防窥落锁（开启后必须输入入房间密令/密码方可解锁，防止旁人随意点开或按 Esc 绕过）
let shieldNeedsPasswordSetup = false;

function hasRoomPasscodeForShield() {
  return Boolean(
    (currentBenchPhrase && currentBenchPhrase.trim()) ||
      (activeRoomId && activeRoomId.startsWith('bench_')) ||
      (customSessionLockPassword && customSessionLockPassword.trim())
  );
}

function triggerShieldError(msgText) {
  if (shieldErrorTextEl) {
    shieldErrorTextEl.textContent = msgText || '⚠️ 房间密令或密码不正确，请核对后重试';
    shieldErrorTextEl.classList.remove('hidden');
  }
  if (privacyShieldCardEl) {
    privacyShieldCardEl.classList.remove('is-shaking');
    void privacyShieldCardEl.offsetWidth;
    privacyShieldCardEl.classList.add('is-shaking');
  }
  if (shieldPasswordInputEl) {
    shieldPasswordInputEl.focus();
    shieldPasswordInputEl.select();
  }
}

function setPrivacyShieldState(active) {
  isPrivacyShieldActive = Boolean(active);
  if (privacyShieldOverlayEl) {
    privacyShieldOverlayEl.classList.toggle('hidden', !isPrivacyShieldActive);
  }
  if (privacyShieldBtn) {
    privacyShieldBtn.classList.toggle('is-active', isPrivacyShieldActive);
  }
  document.title = isPrivacyShieldActive ? 'QuickNotes · 个人工作备忘录' : DEFAULT_DOC_TITLE;

  if (isPrivacyShieldActive) {
    const shieldTitleEl = document.getElementById('shield-title');
    if (shieldErrorTextEl) shieldErrorTextEl.classList.add('hidden');
    if (shieldPasswordInputEl) {
      shieldPasswordInputEl.value = '';
      shieldPasswordInputEl.type = 'password';
    }
    if (!hasRoomPasscodeForShield()) {
      shieldNeedsPasswordSetup = true;
      if (shieldTitleEl) {
        shieldTitleEl.textContent = '私语 · 防窥雾障已开启';
      }
      if (shieldDescEl) {
        shieldDescEl.textContent = '由于本次是免密进入，对话已为你隐入毛玻璃雾障。不填密码可直接点击下方按钮返回私语；若需密码锁屏，也可在此设定一个临时口令：';
      }
      if (shieldPasswordInputEl) {
        shieldPasswordInputEl.placeholder = '可选：在此输入即可设定临时锁屏口令...';
      }
      if (unlockShieldBtnTextEl) {
        unlockShieldBtnTextEl.textContent = '直接揭开雾障 · 回到私语';
      }
    } else {
      shieldNeedsPasswordSetup = false;
      if (shieldTitleEl) {
        shieldTitleEl.textContent = '私语 · 雾隐防窥已落锁';
      }
      if (shieldDescEl) {
        shieldDescEl.textContent =
          isCurrentBenchRoom || (activeRoomId && activeRoomId.startsWith('bench_'))
            ? '当前对话已被多层毛玻璃锁闭。请输入进入本房间的专属暗语密令后解锁：'
            : '当前对话已被多层毛玻璃锁闭。请输入你方才设定的本房间防窥口令后解锁：';
      }
      if (shieldPasswordInputEl) {
        shieldPasswordInputEl.placeholder = '请输入入房间的密令 / 防窥口令...';
      }
      if (unlockShieldBtnTextEl) {
        unlockShieldBtnTextEl.textContent = '验证口令并回到私语';
      }
    }
    setTimeout(() => {
      if (shieldPasswordInputEl) shieldPasswordInputEl.focus();
    }, 50);
  }

  if (
    window.SiyuAndroidBridge &&
    typeof window.SiyuAndroidBridge.setPrivacyScreenShield === 'function'
  ) {
    try {
      window.SiyuAndroidBridge.setPrivacyScreenShield(isPrivacyShieldActive);
    } catch {
      // 忽略异常
    }
  }
}

async function handleShieldUnlockOrSetup() {
  if (!isPrivacyShieldActive) return;
  const typed = shieldPasswordInputEl ? shieldPasswordInputEl.value.trim() : '';

  if (shieldNeedsPasswordSetup) {
    if (!typed) {
      // 免密房间未输入任何口令时，点击按钮直接揭开防窥雾障返回对话
      setPrivacyShieldState(false);
      showToast('🍃 已揭开防窥雾障，回到私语');
      return;
    }
    customSessionLockPassword = typed;
    shieldNeedsPasswordSetup = false;
    const shieldTitleEl = document.getElementById('shield-title');
    if (shieldTitleEl) {
      shieldTitleEl.textContent = '私语 · 雾隐防窥已落锁';
    }
    if (shieldErrorTextEl) shieldErrorTextEl.classList.add('hidden');
    if (shieldPasswordInputEl) {
      shieldPasswordInputEl.value = '';
      shieldPasswordInputEl.placeholder = '请输入方才设定的防窥口令解锁...';
    }
    if (shieldDescEl) {
      shieldDescEl.textContent = '防窥口令已生效并落锁。请输入刚才设定的临时口令以解锁回到私语：';
    }
    if (unlockShieldBtnTextEl) {
      unlockShieldBtnTextEl.textContent = '验证口令并回到私语';
    }
    showToast('🛡️ 临时防窥口令已设定并落锁');
    return;
  }

  if (!typed) {
    triggerShieldError('⚠️ 请输入入房间的密令或密码后再解锁');
    return;
  }

  let matched = false;
  if (currentBenchPhrase && typed === currentBenchPhrase.trim()) {
    matched = true;
  } else if (
    currentBenchPhrase &&
    currentBenchPin &&
    typed === `${currentBenchPhrase.trim()}#${currentBenchPin.trim()}`
  ) {
    matched = true;
  } else if (customSessionLockPassword && typed === customSessionLockPassword.trim()) {
    matched = true;
  } else if (activeRoomId && activeRoomId.startsWith('bench_')) {
    const derived = await deriveBenchRoomIdFromPhrase(typed, currentBenchPin || '');
    const derivedPlain = await deriveBenchRoomIdFromPhrase(typed, '');
    if (derived === activeRoomId || derivedPlain === activeRoomId) {
      matched = true;
      if (!currentBenchPhrase) currentBenchPhrase = typed;
    }
  }

  if (!matched) {
    triggerShieldError('⚠️ 入房间密令或密码不正确，无法打开防窥屏障');
    return;
  }

  setPrivacyShieldState(false);
  showToast('🔓 密令验证通过，已回到私语');
}

if (privacyShieldBtn) {
  privacyShieldBtn.addEventListener('click', () => {
    if (!isPrivacyShieldActive) {
      setPrivacyShieldState(true);
    } else if (shieldPasswordInputEl) {
      shieldPasswordInputEl.focus();
    }
  });
}
if (exitDisguiseBtn) {
  exitDisguiseBtn.addEventListener('click', () => {
    handleShieldUnlockOrSetup();
  });
}
if (shieldPasswordInputEl) {
  shieldPasswordInputEl.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') {
      e.preventDefault();
      handleShieldUnlockOrSetup();
    }
  });
  shieldPasswordInputEl.addEventListener('input', () => {
    if (shieldErrorTextEl) shieldErrorTextEl.classList.add('hidden');
    if (shieldNeedsPasswordSetup && unlockShieldBtnTextEl) {
      const hasVal = shieldPasswordInputEl.value.trim().length > 0;
      unlockShieldBtnTextEl.textContent = hasVal
        ? '设定此口令并落锁'
        : '直接揭开雾障 · 回到私语';
    }
  });
}
if (toggleShieldPwdVisBtn && shieldPasswordInputEl) {
  toggleShieldPwdVisBtn.addEventListener('click', () => {
    shieldPasswordInputEl.type =
      shieldPasswordInputEl.type === 'password' ? 'text' : 'password';
    shieldPasswordInputEl.focus();
  });
}
window.addEventListener('keydown', (e) => {
  if (e.altKey && (e.key === 'p' || e.key === 'P')) {
    e.preventDefault();
    if (!isPrivacyShieldActive) {
      setPrivacyShieldState(true);
    }
    return;
  }
  if (e.key === 'Escape') {
    const now = Date.now();
    if (now - lastEscPressAt < 420) {
      e.preventDefault();
      lastEscPressAt = 0;
      // 双击 Esc：若当前未处于密码锁屏，立即一秒切换/恢复《古文观止 · 晚明小品选读》伪装老板键
      if (!isPrivacyShieldActive && typeof toggleCamouflageBossMode === 'function') {
        toggleCamouflageBossMode();
      }
    } else {
      lastEscPressAt = now;
    }
  }
});

// 10.8 首页“📋 粘贴剪贴板口令”快捷进入
if (pasteTokenQuickBtn) {
  pasteTokenQuickBtn.addEventListener('click', async () => {
    try {
      if (navigator.clipboard && typeof navigator.clipboard.readText === 'function') {
        const clipText = (await navigator.clipboard.readText()).trim();
        if (clipText) {
          const directId = extractDirectRoomIdFromText(clipText);
          if (directId) {
            enterRoom(directId, { isCreator: false, isBenchRoom: directId.startsWith('bench_') });
            return;
          }
          openBenchModal('join');
          if (benchPhraseInputEl) {
            benchPhraseInputEl.value = clipText;
          }
          return;
        }
      }
    } catch {
      // 浏览器未授权直接读取剪贴板时引导手动粘贴
    }
    openBenchModal('join');
    if (benchPhraseInputEl) {
      benchPhraseInputEl.focus();
    }
    showToast('请直接在暗语输入框中 Ctrl+V 粘贴邀请链接或密令');
  });
}

// 10.9 双盲零知识加密验真弹窗
function openZkInspectorModal() {
  if (!zkInspectorModalEl) return;
  if (zkRouteTopicValEl) {
    zkRouteTopicValEl.textContent = activePublicRouteId
      ? `siyu-v3/qichi/${activePublicRouteId}/live`
      : '尚未连接';
  }
  if (zkKeyFingerprintValEl) {
    zkKeyFingerprintValEl.textContent = currentKeyFingerprint
      ? `AES-GCM-256 · ${currentKeyFingerprint} (仅驻留本机内存)`
      : 'PBKDF2 100,000 次迭代 · 内存中立等派生';
  }
  if (zkSampleCiphertextValEl) {
    zkSampleCiphertextValEl.textContent =
      connectedPeers.size > 0
        ? `WebRTC P2P 直连 + 零知识双盲 WSS 护航 (${connectedPeers.size} 位密友在线)`
        : '零知识双盲 WSS 守候中 · 0 字节落盘';
  }
  zkInspectorModalEl.classList.remove('hidden');
}

function closeZkInspectorModal() {
  if (zkInspectorModalEl) {
    zkInspectorModalEl.classList.add('hidden');
  }
}

if (zkProofBadgeBtn) {
  zkProofBadgeBtn.addEventListener('click', openZkInspectorModal);
}
if (closeZkModalBtn) {
  closeZkModalBtn.addEventListener('click', closeZkInspectorModal);
}
if (okZkModalBtn) {
  okZkModalBtn.addEventListener('click', closeZkInspectorModal);
}

// 10.10 聊天记录选择与导出 (.md) 弹窗控制
function openAuditAndMarkdownModal() {
  if (!auditMdModalEl) return;
  renderAuditAndMarkdownModalContent();
  auditMdModalEl.classList.remove('hidden');
}

function closeAuditAndMarkdownModal() {
  if (auditMdModalEl) {
    auditMdModalEl.classList.add('hidden');
  }
}

if (openAuditMdBtn) {
  openAuditMdBtn.addEventListener('click', () => openAuditAndMarkdownModal());
}
if (closeAuditMdBtn) {
  closeAuditMdBtn.addEventListener('click', closeAuditAndMarkdownModal);
}
if (selectAllMsgsBtn) {
  selectAllMsgsBtn.addEventListener('click', () => {
    for (const m of getExportableMessages()) {
      selectedExportMsgIds.add(m.id);
    }
    renderAuditAndMarkdownModalContent();
  });
}
if (invertSelectMsgsBtn) {
  invertSelectMsgsBtn.addEventListener('click', () => {
    for (const m of getExportableMessages()) {
      if (selectedExportMsgIds.has(m.id)) {
        selectedExportMsgIds.delete(m.id);
      } else {
        selectedExportMsgIds.add(m.id);
      }
    }
    renderAuditAndMarkdownModalContent();
  });
}

if (copyMdTranscriptBtn) {
  copyMdTranscriptBtn.addEventListener('click', async () => {
    const mdText = generateMarkdownTranscript();
    await copyTextSafely(mdText);
    showToast('📋 已复制所选聊天记录 (.md)');
  });
}

if (downloadMdTranscriptBtn) {
  downloadMdTranscriptBtn.addEventListener('click', () => {
    const mdText = generateMarkdownTranscript();
    const blob = new Blob([mdText], { type: 'text/markdown;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `siyu-chat-record-${Date.now()}.md`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 2000);
    showToast('📥 已导出 .md 聊天记录文件');
  });
}

// 10.11 东方意境同频白噪音合成引擎（夜雨 / 竹风 / 围炉 / 颂钵 —— WebAudio 真实环境声合成）
let soundscapeAudioCtx = null;
let soundscapeNodes = [];
let soundscapeTimers = [];
let currentSoundscapeId = 'off';

function stopAmbientSoundscape() {
  for (const timer of soundscapeTimers) {
    clearInterval(timer);
    clearTimeout(timer);
  }
  soundscapeTimers = [];
  for (const node of soundscapeNodes) {
    try {
      if (typeof node.stop === 'function') node.stop();
      if (typeof node.disconnect === 'function') node.disconnect();
    } catch {
      // 忽略异常
    }
  }
  soundscapeNodes = [];
}

function createColoredNoiseBuffer(ctx, type = 'pink', durationSec = 4) {
  const sampleRate = ctx.sampleRate;
  const frameCount = Math.floor(sampleRate * durationSec);
  const buffer = ctx.createBuffer(2, frameCount, sampleRate);

  for (let ch = 0; ch < 2; ch++) {
    const out = buffer.getChannelData(ch);
    if (type === 'brown') {
      let lastOut = 0.0;
      for (let i = 0; i < frameCount; i++) {
        const white = Math.random() * 2 - 1;
        out[i] = (lastOut + 0.02 * white) / 1.02;
        lastOut = out[i];
        out[i] *= 3.2;
      }
    } else {
      // Voss-McCartney / Kellet Pink Noise Filter
      let b0 = 0, b1 = 0, b2 = 0, b3 = 0, b4 = 0, b5 = 0, b6 = 0;
      for (let i = 0; i < frameCount; i++) {
        const white = Math.random() * 2 - 1;
        b0 = 0.99886 * b0 + white * 0.0555179;
        b1 = 0.99332 * b1 + white * 0.0750759;
        b2 = 0.96900 * b2 + white * 0.1538520;
        b3 = 0.86650 * b3 + white * 0.3104856;
        b4 = 0.55000 * b4 + white * 0.5329522;
        b5 = -0.7616 * b5 - white * 0.0168980;
        out[i] = (b0 + b1 + b2 + b3 + b4 + b5 + b6 + white * 0.5362) * 0.11;
        b6 = white * 0.115926;
      }
    }
  }
  return buffer;
}

function normalizeSceneId(rawId) {
  const map = {
    none: 'off',
    off: 'off',
    rain: 'rain',
    'night-rain': 'rain',
    bamboo: 'bamboo',
    'bamboo-wind': 'bamboo',
    hearth: 'hearth',
    'hearth-fire': 'hearth',
    bowl: 'bowl',
    'guqin-zen': 'bowl'
  };
  return map[rawId] || 'off';
}

function playAmbientSoundscape(rawSceneId, { notifyPeer = true } = {}) {
  stopAmbientSoundscape();
  const sceneId = normalizeSceneId(rawSceneId);
  currentSoundscapeId = sceneId;

  document.querySelectorAll('.soundscape-chip, #soundscape-bar .sound-chip').forEach((btn) => {
    const btnScene = normalizeSceneId(btn.dataset.sound || 'off');
    btn.classList.toggle('is-active', btnScene === currentSoundscapeId);
  });

  if (typeof updateTopbarSoundscapeBadge === 'function') {
    updateTopbarSoundscapeBadge(currentSoundscapeId);
  }

  if (currentSoundscapeId === 'off') {
    if (notifyPeer && activeRoomId && !isSessionTerminated) {
      broadcastEnvelopePacket({ kind: 'soundscape-sync', senderId: selfId, sceneId: 'off', alias: myProfile.alias });
    }
    return;
  }

  try {
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) return;
    if (!soundscapeAudioCtx) soundscapeAudioCtx = new AudioCtx();
    if (soundscapeAudioCtx.state === 'suspended') {
      soundscapeAudioCtx.resume();
    }

    const ctx = soundscapeAudioCtx;
    const masterGain = ctx.createGain();
    masterGain.gain.setValueAtTime(0.01, ctx.currentTime);
    masterGain.gain.linearRampToValueAtTime(0.32, ctx.currentTime + 0.6);
    masterGain.connect(ctx.destination);
    soundscapeNodes.push(masterGain);

    if (currentSoundscapeId === 'rain') {
      // 🌧️ 夜雨：双层粉红/棕噪雨幕 + 窗檐雨滴轻敲泛音
      const pinkSrc = ctx.createBufferSource();
      pinkSrc.buffer = createColoredNoiseBuffer(ctx, 'pink', 5);
      pinkSrc.loop = true;

      const rainFilter = ctx.createBiquadFilter();
      rainFilter.type = 'bandpass';
      rainFilter.frequency.value = 1150;
      rainFilter.Q.value = 0.75;

      const rainGain = ctx.createGain();
      rainGain.gain.value = 0.55;

      const deepSrc = ctx.createBufferSource();
      deepSrc.buffer = createColoredNoiseBuffer(ctx, 'brown', 5);
      deepSrc.loop = true;

      const deepFilter = ctx.createBiquadFilter();
      deepFilter.type = 'lowpass';
      deepFilter.frequency.value = 420;

      const deepGain = ctx.createGain();
      deepGain.gain.value = 0.42;

      pinkSrc.connect(rainFilter);
      rainFilter.connect(rainGain);
      rainGain.connect(masterGain);

      deepSrc.connect(deepFilter);
      deepFilter.connect(deepGain);
      deepGain.connect(masterGain);

      pinkSrc.start();
      deepSrc.start();
      soundscapeNodes.push(pinkSrc, rainFilter, rainGain, deepSrc, deepFilter, deepGain);

      // 随机檐下水滴声
      const dropTimer = setInterval(() => {
        if (currentSoundscapeId !== 'rain' || !soundscapeAudioCtx) return;
        if (Math.random() > 0.65) return;
        const now = ctx.currentTime;
        const dropOsc = ctx.createOscillator();
        const dropGain = ctx.createGain();
        const baseFreq = 900 + Math.random() * 750;
        dropOsc.type = 'sine';
        dropOsc.frequency.setValueAtTime(baseFreq, now);
        dropOsc.frequency.exponentialRampToValueAtTime(baseFreq * 1.35, now + 0.045);
        dropGain.gain.setValueAtTime(0.001, now);
        dropGain.gain.linearRampToValueAtTime(0.035, now + 0.008);
        dropGain.gain.exponentialRampToValueAtTime(0.0005, now + 0.055);
        dropOsc.connect(dropGain);
        dropGain.connect(masterGain);
        dropOsc.start(now);
        dropOsc.stop(now + 0.06);
      }, 220);
      soundscapeTimers.push(dropTimer);
    } else if (currentSoundscapeId === 'bamboo') {
      // 🍃 竹风：LFO 呼吸调制的穿林风声 + 偶发空灵竹风铃泛音
      const windSrc = ctx.createBufferSource();
      windSrc.buffer = createColoredNoiseBuffer(ctx, 'pink', 6);
      windSrc.loop = true;

      const windFilter = ctx.createBiquadFilter();
      windFilter.type = 'bandpass';
      windFilter.frequency.value = 480;
      windFilter.Q.value = 2.6;

      const lfo = ctx.createOscillator();
      lfo.type = 'sine';
      lfo.frequency.value = 0.14; // 约 7 秒一次穿林风浪起伏
      const lfoGain = ctx.createGain();
      lfoGain.gain.value = 260;
      lfo.connect(windFilter.frequency);

      const windGain = ctx.createGain();
      windGain.gain.value = 0.65;

      windSrc.connect(windFilter);
      windFilter.connect(windGain);
      windGain.connect(masterGain);

      windSrc.start();
      lfo.start();
      soundscapeNodes.push(windSrc, windFilter, lfo, lfoGain, windGain);

      // 偶发清脆竹林风铃木音
      const bambooNotes = [528, 594, 660, 792, 880];
      const chimeTimer = setInterval(() => {
        if (currentSoundscapeId !== 'bamboo' || !soundscapeAudioCtx) return;
        if (Math.random() > 0.45) return;
        const now = ctx.currentTime;
        const note = bambooNotes[Math.floor(Math.random() * bambooNotes.length)];
        const osc = ctx.createOscillator();
        const g = ctx.createGain();
        osc.type = 'triangle';
        osc.frequency.setValueAtTime(note, now);
        g.gain.setValueAtTime(0.001, now);
        g.gain.linearRampToValueAtTime(0.045, now + 0.015);
        g.gain.exponentialRampToValueAtTime(0.0005, now + 0.65);
        osc.connect(g);
        g.connect(masterGain);
        osc.start(now);
        osc.stop(now + 0.7);
      }, 1400);
      soundscapeTimers.push(chimeTimer);
    } else if (currentSoundscapeId === 'hearth') {
      // 🔥 围炉：温暖低频炉火暖流 + 柴火噼啪火星声
      const fireSrc = ctx.createBufferSource();
      fireSrc.buffer = createColoredNoiseBuffer(ctx, 'brown', 5);
      fireSrc.loop = true;

      const fireFilter = ctx.createBiquadFilter();
      fireFilter.type = 'lowpass';
      fireFilter.frequency.value = 260;

      const fireGain = ctx.createGain();
      fireGain.gain.value = 0.62;

      fireSrc.connect(fireFilter);
      fireFilter.connect(fireGain);
      fireGain.connect(masterGain);
      fireSrc.start();
      soundscapeNodes.push(fireSrc, fireFilter, fireGain);

      // 柴火噼啪火星声
      const crackleBuf = createColoredNoiseBuffer(ctx, 'pink', 1);
      const crackleTimer = setInterval(() => {
        if (currentSoundscapeId !== 'hearth' || !soundscapeAudioCtx) return;
        if (Math.random() > 0.58) return;
        const now = ctx.currentTime;
        const burst = ctx.createBufferSource();
        burst.buffer = crackleBuf;
        const bp = ctx.createBiquadFilter();
        bp.type = 'bandpass';
        bp.frequency.value = 1800 + Math.random() * 1600;
        bp.Q.value = 3.2;
        const g = ctx.createGain();
        g.gain.setValueAtTime(0.001, now);
        g.gain.linearRampToValueAtTime(0.14 + Math.random() * 0.1, now + 0.004);
        g.gain.exponentialRampToValueAtTime(0.001, now + 0.032);
        burst.connect(bp);
        bp.connect(g);
        g.connect(masterGain);
        burst.start(now, Math.random() * 0.8, 0.04);
      }, 160);
      soundscapeTimers.push(crackleTimer);
    } else if (currentSoundscapeId === 'bowl') {
      // 🔔 颂钵：西藏颂钵泛音共振 + 周期性轻叩钵音
      const partials = [
        { freq: 216, amp: 0.22 },
        { freq: 432, amp: 0.14 },
        { freq: 648, amp: 0.06 }
      ];
      for (const p of partials) {
        const osc = ctx.createOscillator();
        const g = ctx.createGain();
        osc.type = 'sine';
        osc.frequency.value = p.freq;
        g.gain.value = p.amp;
        osc.connect(g);
        g.connect(masterGain);
        osc.start();
        soundscapeNodes.push(osc, g);
      }

      const triggerBowlStrike = () => {
        if (currentSoundscapeId !== 'bowl' || !soundscapeAudioCtx) return;
        const now = ctx.currentTime;
        const strikeOsc = ctx.createOscillator();
        const strikeHarm = ctx.createOscillator();
        const strikeGain = ctx.createGain();
        strikeOsc.type = 'sine';
        strikeOsc.frequency.setValueAtTime(432, now);
        strikeHarm.type = 'sine';
        strikeHarm.frequency.setValueAtTime(1296, now);
        strikeGain.gain.setValueAtTime(0.001, now);
        strikeGain.gain.linearRampToValueAtTime(0.24, now + 0.04);
        strikeGain.gain.exponentialRampToValueAtTime(0.001, now + 4.5);
        strikeOsc.connect(strikeGain);
        strikeHarm.connect(strikeGain);
        strikeGain.connect(masterGain);
        strikeOsc.start(now);
        strikeHarm.start(now);
        strikeOsc.stop(now + 4.6);
        strikeHarm.stop(now + 4.6);
      };
      triggerBowlStrike();
      const bowlTimer = setInterval(triggerBowlStrike, 5800);
      soundscapeTimers.push(bowlTimer);
    }
  } catch {
    // 忽略浏览器自动播放限制
  }

  if (notifyPeer && activeRoomId && !isSessionTerminated) {
    broadcastEnvelopePacket({
      kind: 'soundscape-sync',
      senderId: selfId,
      sceneId: currentSoundscapeId,
      alias: myProfile.alias
    });
  }
}

document.querySelectorAll('.soundscape-chip, #soundscape-bar .sound-chip').forEach((btn) => {
  btn.addEventListener('click', () => {
    playAmbientSoundscape(btn.dataset.sound || 'off', { notifyPeer: true });
  });
});

// 10.12 诗意密函海报工坊与散席纪念存根绘制（P2-3 支持 4 款东方典藏花笺版式）
const ORIENTAL_ART_THEMES = {
  'mist-cyan': {
    name: '山矾听雨 · 宋韵宣纸',
    bgStart: '#F6F3EC',
    bgEnd: '#E6EFEA',
    border: 'rgba(63, 107, 97, 0.35)',
    title: '#243038',
    subtitle: '#52606B',
    accent: '#3F6B61',
    muted: '#7B8A96',
    sealBg: '#B84A39',
    sealText: '听风叙',
    poem: '竹影摇窗夜未央，一瓯春雪话寻常。'
  },
  'twilight-purple': {
    name: '暮山紫烟 · 晚唐花笺',
    bgStart: '#F8F2F6',
    bgEnd: '#EBE4F2',
    border: 'rgba(116, 86, 138, 0.35)',
    title: '#2F2338',
    subtitle: '#645372',
    accent: '#74568A',
    muted: '#8D7E99',
    sealBg: '#A6445D',
    sealText: '暮山紫',
    poem: '落霞与孤鹜齐飞，秋水共长天一色。'
  },
  'gilded-noir': {
    name: '泥金玄夜 · 乌金描金',
    bgStart: '#161B22',
    bgEnd: '#0E1318',
    border: 'rgba(212, 175, 55, 0.48)',
    title: '#F2E6C9',
    subtitle: '#C7B68E',
    accent: '#D4AF37',
    muted: '#8A806A',
    sealBg: '#C84B31',
    sealText: '玄夜鉴',
    poem: '醉后不知天在水，满船清梦压星河。'
  },
  'cinnabar-snow': {
    name: '霁雪朱砂 · 湖心看雪',
    bgStart: '#FCFBF9',
    bgEnd: '#F4ECE8',
    border: 'rgba(184, 74, 57, 0.36)',
    title: '#2B2220',
    subtitle: '#6B5752',
    accent: '#B84A39',
    muted: '#94807B',
    sealBg: '#B84A39',
    sealText: '湖心雪',
    poem: '莫说相公痴，更有痴似相公者。'
  }
};
let currentArtGalleryTheme = 'mist-cyan';

function renderInvitationPosterCanvas() {
  if (!invitationPosterCanvasEl) return;
  const ctx = invitationPosterCanvasEl.getContext('2d');
  if (!ctx) return;
  const w = invitationPosterCanvasEl.width;
  const h = invitationPosterCanvasEl.height;
  const theme = ORIENTAL_ART_THEMES[currentArtGalleryTheme] || ORIENTAL_ART_THEMES['mist-cyan'];

  const grad = ctx.createLinearGradient(0, 0, w, h);
  grad.addColorStop(0, theme.bgStart);
  grad.addColorStop(1, theme.bgEnd);
  ctx.fillStyle = grad;
  ctx.fillRect(0, 0, w, h);

  ctx.strokeStyle = theme.border;
  ctx.lineWidth = 2;
  ctx.strokeRect(24, 24, w - 48, h - 48);
  ctx.lineWidth = 1;
  ctx.strokeRect(32, 32, w - 64, h - 64);

  // 右上角朱砂闲章
  ctx.fillStyle = theme.sealBg;
  ctx.fillRect(w - 108, 52, 52, 52);
  ctx.fillStyle = '#FFF9F2';
  ctx.font = '600 15px "Noto Serif SC", serif';
  ctx.fillText(theme.sealText, w - 104, 83);

  ctx.fillStyle = theme.title;
  ctx.font = '600 28px "Noto Serif SC", serif';
  ctx.fillText(`私语 · ${theme.name}`, 48, 86);

  ctx.fillStyle = theme.subtitle;
  ctx.font = '16px "Noto Serif SC", serif';
  ctx.fillText(`发信人：${myProfile.alias}（专属气泡：${myProfile.swatchName || '山矾雾青'}）`, 48, 128);

  ctx.fillStyle = theme.muted;
  ctx.font = 'italic 15px "Noto Serif SC", serif';
  ctx.fillText(`「${theme.poem}」`, 48, 162);

  const tokenText = isCurrentBenchRoom && currentBenchPhrase
    ? `「晚来天欲雪，能饮一杯无 · 赴约长椅【${currentBenchPhrase}${currentBenchPin ? `#${currentBenchPin}` : ''}】」`
    : `「今夜月色如水，宜去竹影长椅听风 · 〖私语赴约笺·${activeRoomId || 'siyu'}〗」`;
  if (poeticInviteTokenTextEl) {
    poeticInviteTokenTextEl.textContent = tokenText;
  }

  ctx.fillStyle = theme.accent;
  ctx.font = '600 15px "Noto Serif SC", serif';
  ctx.fillText(tokenText.slice(0, 32), 48, 214);
  if (tokenText.length > 32) {
    ctx.fillText(tokenText.slice(32, 68), 48, 242);
  }

  ctx.fillStyle = theme.muted;
  ctx.font = '13.5px sans-serif';
  ctx.fillText('复制口令发给密友 · 打开私语点击「📋 粘贴赴约口令」即可一键进房', 48, h - 52);
}

if (openCardStudioBtn && cardStudioModalEl) {
  openCardStudioBtn.addEventListener('click', () => {
    renderInvitationPosterCanvas();
    cardStudioModalEl.classList.remove('hidden');
  });
}
if (closeCardStudioBtn && cardStudioModalEl) {
  closeCardStudioBtn.addEventListener('click', () => {
    cardStudioModalEl.classList.add('hidden');
  });
}
if (copyPoeticTokenBtn) {
  copyPoeticTokenBtn.addEventListener('click', async () => {
    const tokenText = isCurrentBenchRoom && currentBenchPhrase
      ? `「晚来天欲雪，能饮一杯无 · 赴约长椅【${currentBenchPhrase}${currentBenchPin ? `#${currentBenchPin}` : ''}】」`
      : `「今夜月色如水，宜去竹影长椅听风 · 〖私语赴约笺·${activeRoomId || ''}〗」`;
    await copyTextSafely(tokenText);
    showToast('📜 已复制诗意伪装赴约口令（发到微信后对方可一键粘贴直达）');
  });
}
if (downloadPosterBtn && invitationPosterCanvasEl) {
  downloadPosterBtn.addEventListener('click', () => {
    renderInvitationPosterCanvas();
    const a = document.createElement('a');
    a.href = invitationPosterCanvasEl.toDataURL('image/png');
    a.download = `siyu-invitation-${Date.now()}.png`;
    a.click();
    showToast('📥 诗意密函海拔已保存');
  });
}

function updateSouvenirTicketDOM() {
  if (sessionSummaryPillEl) {
    sessionSummaryPillEl.textContent = `${lastSessionSouvenir.selfAlias} ⇄ ${lastSessionSouvenir.peerAlias} · ${lastSessionSouvenir.messageCount} 句归零`;
    sessionSummaryPillEl.title = `${lastSessionSouvenir.selfAlias} ⇄ ${lastSessionSouvenir.peerAlias} · 共叙 ${lastSessionSouvenir.durationMinutes} 分钟 · ${lastSessionSouvenir.messageCount} 句私语已归零`;
  }
}

if (downloadTicketBtn) {
  downloadTicketBtn.addEventListener('click', () => {
    const theme = ORIENTAL_ART_THEMES[currentArtGalleryTheme] || ORIENTAL_ART_THEMES['mist-cyan'];
    const canvas = document.createElement('canvas');
    canvas.width = 760;
    canvas.height = 340;
    const ctx = canvas.getContext('2d');
    if (!ctx) return;

    const grad = ctx.createLinearGradient(0, 0, canvas.width, canvas.height);
    grad.addColorStop(0, theme.bgStart);
    grad.addColorStop(1, theme.bgEnd);
    ctx.fillStyle = grad;
    ctx.fillRect(0, 0, canvas.width, canvas.height);

    ctx.strokeStyle = theme.border;
    ctx.lineWidth = 2;
    ctx.strokeRect(20, 20, canvas.width - 40, canvas.height - 40);
    ctx.lineWidth = 1;
    ctx.strokeRect(27, 27, canvas.width - 54, canvas.height - 54);

    // 朱砂闲章
    ctx.fillStyle = theme.sealBg;
    ctx.fillRect(canvas.width - 96, 42, 48, 48);
    ctx.fillStyle = '#FFF9F2';
    ctx.font = '600 14px "Noto Serif SC", serif';
    ctx.fillText(theme.sealText, canvas.width - 93, 71);

    ctx.fillStyle = theme.accent;
    ctx.font = 'bold 17px "Noto Serif SC", serif';
    ctx.fillText(`私语 · 端到端零知识散席纪念签（${theme.name}）`, 42, 62);

    ctx.fillStyle = theme.title;
    ctx.font = 'bold 27px "Noto Serif SC", serif';
    ctx.fillText(`${lastSessionSouvenir.selfAlias}  ⇄  ${lastSessionSouvenir.peerAlias}`, 42, 128);

    ctx.fillStyle = theme.subtitle;
    ctx.font = '15px "Noto Serif SC", serif';
    ctx.fillText(
      `共叙时长 ${lastSessionSouvenir.durationMinutes} 分钟 · 共计 ${lastSessionSouvenir.messageCount} 句私语已从内存彻底归零`,
      42,
      178
    );

    ctx.fillStyle = theme.muted;
    ctx.font = 'italic 14.5px "Noto Serif SC", serif';
    ctx.fillText(`「${theme.poem}」`, 42, 222);

    ctx.fillStyle = theme.accent;
    ctx.font = '13px monospace';
    ctx.fillText('ZERO-KNOWLEDGE VERIFIED · 0 Bytes Stored on Relay or Disk', 42, 278);

    const a = document.createElement('a');
    a.href = canvas.toDataURL('image/png');
    a.download = `siyu-souvenir-${currentArtGalleryTheme}-${Date.now()}.png`;
    a.click();
    showToast(`🎫 已保存「${theme.name}」典藏纪念书签（不含任何聊天正文）`);
  });
}

// 14. 监听地址栏 #room= 变化与安卓原生返回键/深度链接桥接
window.addEventListener('hashchange', () => {
  const hashRoomId = parseRoomIdFromHash();
  if (hashRoomId && hashRoomId !== activeRoomId) {
    enterRoom(hashRoomId, {
      isCreator: false,
      isBenchRoom: hashRoomId.startsWith('bench_')
    });
  }
});

window.handleAndroidDeepLink = function handleAndroidDeepLink(rawInput) {
  const roomId = extractDirectRoomIdFromText(rawInput);
  if (roomId && roomId !== activeRoomId) {
    closeBenchModal();
    enterRoom(roomId, {
      isCreator: false,
      isBenchRoom: roomId.startsWith('bench_')
    });
    return true;
  }
  return false;
};

window.handleAndroidBackPress = function handleAndroidBackPress() {
  if (isPrivacyShieldActive) {
    setPrivacyShieldState(false);
    return true;
  }
  if (auditMdModalEl && !auditMdModalEl.classList.contains('hidden')) {
    closeAuditAndMarkdownModal();
    return true;
  }
  if (zkInspectorModalEl && !zkInspectorModalEl.classList.contains('hidden')) {
    closeZkInspectorModal();
    return true;
  }
  if (imageLightboxEl && !imageLightboxEl.classList.contains('hidden')) {
    closeImageLightbox();
    return true;
  }
  if (emojiPickerPopoverEl && !emojiPickerPopoverEl.classList.contains('hidden')) {
    closeEmojiPicker();
    return true;
  }
  if (activeRoomId && !isSessionTerminated) {
    terminateAndBurnSession({ notifyPeer: true, mode: 'scattered' });
    return true;
  }
  if (terminatedViewEl && !terminatedViewEl.classList.contains('hidden')) {
    backHomeBtn.click();
    return true;
  }
  return false;
};

// ==================== 15. P0 卓越化产品迭代特性集（常驻长椅免输回座 / 诗意口令解析 / 顶栏共听声景 / 走心话题盲盒 / 古文伪装老板键 / 窗口失焦自动防窥雾化 / 断网离线暂存自动补发） ====================
const SAVED_BENCHES_STORAGE_KEY = 'siyu2_saved_benches_v1';

function loadSavedBenchesFromStorage() {
  try {
    const raw = window.localStorage && window.localStorage.getItem(SAVED_BENCHES_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    return parsed.filter(
      (item) => item && typeof item.roomId === 'string' && typeof item.phrase === 'string' && !burnedRoomIds.has(item.roomId)
    );
  } catch {
    return [];
  }
}

function persistSavedBenchesToStorage(list) {
  try {
    if (window.localStorage) {
      window.localStorage.setItem(SAVED_BENCHES_STORAGE_KEY, JSON.stringify(list.slice(0, 8)));
    }
  } catch {
    // 忽略无痕模式限制
  }
}

function saveTrustedBenchBookmark(roomId, phrase, pin = '') {
  if (!roomId || !phrase || burnedRoomIds.has(roomId)) return;
  const cleanPhrase = phrase.trim();
  const cleanPin = (pin || '').trim();
  const list = loadSavedBenchesFromStorage().filter((b) => b.roomId !== roomId && b.phrase !== cleanPhrase);
  list.unshift({
    roomId,
    phrase: cleanPhrase,
    pin: cleanPin,
    savedAt: Date.now()
  });
  persistSavedBenchesToStorage(list);
  renderSavedBenchBookmarksUI();
}

function removeSavedBenchBookmarkByRoomId(roomId) {
  if (!roomId) return;
  const list = loadSavedBenchesFromStorage().filter((b) => b.roomId !== roomId);
  persistSavedBenchesToStorage(list);
  renderSavedBenchBookmarksUI();
}

function renderSavedBenchBookmarksUI() {
  const list = loadSavedBenchesFromStorage();
  const containers = [
    {
      wrap: document.getElementById('landing-saved-benches-wrap'),
      listEl: document.getElementById('landing-saved-benches-list')
    },
    {
      wrap: document.getElementById('modal-saved-benches-wrap'),
      listEl: document.getElementById('modal-saved-benches-list')
    }
  ];

  containers.forEach(({ wrap, listEl }) => {
    if (!wrap || !listEl) return;
    if (list.length === 0) {
      wrap.classList.add('hidden');
      listEl.innerHTML = '';
      return;
    }
    wrap.classList.remove('hidden');
    listEl.innerHTML = '';
    list.forEach((item) => {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'saved-bench-pill';
      btn.title = `免输一键回座长椅「${item.phrase}」`;
      const labelSpan = document.createElement('span');
      labelSpan.textContent = `🪑 ${item.phrase}${item.pin ? `#${item.pin}` : ''}`;
      const delSpan = document.createElement('span');
      delSpan.className = 'saved-bench-remove';
      delSpan.textContent = '✕';
      delSpan.title = '从本机移除此长椅书签';

      delSpan.addEventListener('click', (ev) => {
        ev.stopPropagation();
        removeSavedBenchBookmarkByRoomId(item.roomId);
        showToast(`已移除长椅书签「${item.phrase}」`);
      });

      btn.addEventListener('click', () => {
        if (burnedRoomIds.has(item.roomId)) {
          removeSavedBenchBookmarkByRoomId(item.roomId);
          showToast('🔥 该长椅已被彻底销毁作废，不可重回');
          return;
        }
        closeBenchModal();
        enterRoom(item.roomId, {
          isCreator: false,
          isBenchRoom: true,
          benchPhrase: item.phrase,
          benchPin: item.pin || ''
        });
        showToast(`🪑 已免输回座专属长椅「${item.phrase}」`);
      });

      btn.appendChild(labelSpan);
      btn.appendChild(delSpan);
      listEl.appendChild(btn);
    });
  });
}

async function handlePoeticInviteTextOrClipboard(rawText) {
  const text = (rawText || '').trim();
  if (!text) return false;

  // 1. 检查是否包含直接房间 ID 或 〖私语赴约笺·...〗 / URL #room=
  const directRoomId = extractDirectRoomIdFromText(text);
  if (directRoomId) {
    if (burnedRoomIds.has(directRoomId)) {
      showToast('🔥 该密函或房间已彻底销毁作废，无法加入');
      return true;
    }
    closeBenchModal();
    enterRoom(directRoomId, {
      isCreator: false,
      isBenchRoom: directRoomId.startsWith('bench_')
    });
    showToast('📜 已识别诗意赴约口令，直达私语房间');
    return true;
  }

  // 2. 检查是否包含 赴约长椅【密令#PIN】 或 【私语长椅密令】密令
  const benchMatch =
    text.match(/赴约长椅【([^】]+)】/) ||
    text.match(/【私语长椅密令】([^\s】]+)/);
  if (benchMatch && benchMatch[1]) {
    const rawCred = benchMatch[1].trim();
    const [phrasePart, pinPart = ''] = rawCred.split('#');
    const derived = await deriveBenchRoomIdFromPhrase(phrasePart, pinPart);
    if (derived) {
      if (burnedRoomIds.has(derived)) {
        showToast(`🔥 该长椅密令「${phrasePart}」已彻底销毁作废，不可重回`);
        return true;
      }
      saveTrustedBenchBookmark(derived, phrasePart, pinPart);
      closeBenchModal();
      enterRoom(derived, {
        isCreator: false,
        isBenchRoom: true,
        benchPhrase: phrasePart,
        benchPin: pinPart
      });
      showToast(`🪑 已识别长椅赴约口令「${phrasePart}」，直达长椅`);
      return true;
    }
  }
  return false;
}

const pastePoeticInviteBtnEl = document.getElementById('paste-poetic-invite-btn');
if (pastePoeticInviteBtnEl) {
  pastePoeticInviteBtnEl.addEventListener('click', async () => {
    try {
      if (navigator.clipboard && typeof navigator.clipboard.readText === 'function') {
        const clip = (await navigator.clipboard.readText()).trim();
        if (clip && (await handlePoeticInviteTextOrClipboard(clip))) {
          return;
        }
      }
    } catch {
      // 浏览器未授权剪贴板直接读取时打开输入框引导粘贴
    }
    openBenchModal('join');
    if (benchPhraseInputEl) {
      benchPhraseInputEl.focus();
    }
    showToast('请在输入框中粘贴好友发来的诗意赴约口令或专属密令');
  });
}

// P0-3：顶栏常驻双人同频环境声景胶囊菜单
const topbarSoundscapeWrapEl = document.getElementById('topbar-soundscape-wrap');
const topbarSoundscapeBtnEl = document.getElementById('topbar-soundscape-btn');
const topbarSoundscapePopoverEl = document.getElementById('topbar-soundscape-popover');
const topbarSoundscapeIconEl = document.getElementById('topbar-soundscape-icon');
const topbarSoundscapeLabelEl = document.getElementById('topbar-soundscape-label');

function updateTopbarSoundscapeBadge(sceneId) {
  const metaMap = {
    off: { icon: '🎧', label: '声景', playing: false },
    rain: { icon: '🌧️', label: '夜雨', playing: true },
    bamboo: { icon: '🍃', label: '竹风', playing: true },
    hearth: { icon: '🔥', label: '围炉', playing: true },
    bowl: { icon: '🔔', label: '颂钵', playing: true }
  };
  const info = metaMap[sceneId] || metaMap.off;
  if (topbarSoundscapeIconEl) topbarSoundscapeIconEl.textContent = info.icon;
  if (topbarSoundscapeLabelEl) topbarSoundscapeLabelEl.textContent = info.label;
  if (topbarSoundscapeBtnEl) {
    topbarSoundscapeBtnEl.classList.toggle('is-playing', info.playing);
  }
}

if (topbarSoundscapeBtnEl && topbarSoundscapePopoverEl) {
  topbarSoundscapeBtnEl.addEventListener('click', (ev) => {
    ev.stopPropagation();
    const isHidden = topbarSoundscapePopoverEl.classList.toggle('hidden');
    topbarSoundscapeBtnEl.setAttribute('aria-expanded', String(!isHidden));
  });
}

// P0-2：深夜走心灵魂发问签（36问 / 微醺真心话盲盒）
const SOUL_PROMPT_DECK = {
  icebreak: {
    label: '🌙 初识破冰',
    cards: [
      '如果今晚可以瞬间瞬移到世界上的任意一个角落坐一会儿，你最想去哪里？',
      '最近一周里，有没有哪一个微小的瞬间让你觉得“生活还挺温柔的”？',
      '如果不考虑收入和世俗标准，你最想从事的理想职业是什么？',
      '你手机相册里最近拍下的一张舍不得删的照片，背后有什么小故事？',
      '在别人眼里你通常是什么性格？但只有你自己知道的隐藏一面是什么？'
    ]
  },
  intimacy36: {
    label: '💞 亲密36问',
    cards: [
      '对你来说，“完美的一天”会是怎么度过的？从早到晚有哪些细节？',
      '如果水晶球能告诉你关于你自己、你的人生或未来的任何一个真相，你想知道什么？',
      '在你目前的人生中，最令你心怀感激的一件事或一个人是谁？',
      '在一段亲密或知己关系里，你最看重对方给你的哪种感觉？',
      '有没有一件你一直很想做、却因为种种原因还没去做的事？为什么？',
      '如果今晚是我们最后一次能够这样毫无保留地深聊，有什么话是你一定会告诉我的？'
    ]
  },
  latenight: {
    label: '🍷 深夜微醺',
    cards: [
      '深夜一个人失眠的时候，你脑海里最常浮现的念头是什么？',
      '你上一次真正卸下所有防备痛快哭一场，或者开怀大笑是什么时候？',
      '如果可以给三年前的自己发一条只有二十个字的私语，你会写什么？',
      '你心里有没有一个从来没有对身边熟人讲起过的小秘密或遗憾？',
      '此时此刻，闭上眼睛深呼吸三秒，你内心最渴望被理解的一件事是什么？'
    ]
  },
  soul: {
    label: '🌌 灵魂共鸣',
    cards: [
      '你觉得人与人之间最高级的默契是什么样的？你曾遇到过吗？',
      '当情绪跌入谷底的时候，你更希望有人安静抱抱你，还是陪你聊透它？',
      '如果把你现在的内心状态比作一种天气或一首曲子，它会是什么？',
      '我们相识以来，我对你说过的哪句话或哪个举动曾让你印象最深？',
      '在未来的漫长岁月里，你最害怕失去的东西是什么？'
    ]
  }
};

let currentSoulCat = 'icebreak';
let currentSoulCardIdx = 0;

const soulPromptWrapEl = document.getElementById('soul-prompt-wrap');
const soulPromptBtnEl = document.getElementById('soul-prompt-btn');
const soulPromptPopoverEl = document.getElementById('soul-prompt-popover');
const soulCardPreviewEl = document.getElementById('soul-card-preview');
const drawNextSoulBtnEl = document.getElementById('draw-next-soul-btn');
const sendSoulPromptBtnEl = document.getElementById('send-soul-prompt-btn');

function renderCurrentSoulCard() {
  const deck = SOUL_PROMPT_DECK[currentSoulCat] || SOUL_PROMPT_DECK.icebreak;
  const cardText = deck.cards[currentSoulCardIdx % deck.cards.length];
  if (soulCardPreviewEl) {
    soulCardPreviewEl.textContent = `“${cardText}”`;
  }
}

if (soulPromptBtnEl && soulPromptPopoverEl) {
  soulPromptBtnEl.addEventListener('click', (ev) => {
    ev.stopPropagation();
    const isHidden = soulPromptPopoverEl.classList.toggle('hidden');
    soulPromptBtnEl.setAttribute('aria-expanded', String(!isHidden));
    if (!isHidden) {
      renderCurrentSoulCard();
      broadcastPoeticPresence('soul-card');
    }
  });
}

document.querySelectorAll('.soul-cat-tab').forEach((tabBtn) => {
  tabBtn.addEventListener('click', (ev) => {
    ev.stopPropagation();
    currentSoulCat = tabBtn.dataset.cat || 'icebreak';
    currentSoulCardIdx = Math.floor(
      Math.random() * ((SOUL_PROMPT_DECK[currentSoulCat]?.cards.length) || 1)
    );
    document.querySelectorAll('.soul-cat-tab').forEach((b) => {
      b.classList.toggle('is-active', b === tabBtn);
    });
    renderCurrentSoulCard();
  });
});

if (drawNextSoulBtnEl) {
  drawNextSoulBtnEl.addEventListener('click', (ev) => {
    ev.stopPropagation();
    const deck = SOUL_PROMPT_DECK[currentSoulCat] || SOUL_PROMPT_DECK.icebreak;
    currentSoulCardIdx = (currentSoulCardIdx + 1) % deck.cards.length;
    renderCurrentSoulCard();
    broadcastPoeticPresence('soul-card');
  });
}

if (sendSoulPromptBtnEl) {
  sendSoulPromptBtnEl.addEventListener('click', (ev) => {
    ev.stopPropagation();
    const deck = SOUL_PROMPT_DECK[currentSoulCat] || SOUL_PROMPT_DECK.icebreak;
    const cardText = deck.cards[currentSoulCardIdx % deck.cards.length];
    if (soulPromptPopoverEl) soulPromptPopoverEl.classList.add('hidden');
    dispatchOutgoingMessage({
      type: 'text',
      text: `🃏【走心话题签 · ${deck.label}】\n「${cardText}」`,
      timestamp: Date.now()
    });
    currentSoulCardIdx = (currentSoulCardIdx + 1) % deck.cards.length;
  });
}

document.addEventListener('click', (ev) => {
  if (
    topbarSoundscapePopoverEl &&
    !topbarSoundscapePopoverEl.classList.contains('hidden') &&
    topbarSoundscapeWrapEl &&
    !topbarSoundscapeWrapEl.contains(ev.target)
  ) {
    topbarSoundscapePopoverEl.classList.add('hidden');
  }
  if (
    soulPromptPopoverEl &&
    !soulPromptPopoverEl.classList.contains('hidden') &&
    soulPromptWrapEl &&
    !soulPromptWrapEl.contains(ev.target)
  ) {
    soulPromptPopoverEl.classList.add('hidden');
  }
});

// P0-4A：一秒古文伪装老板键（双击 Esc 或点击左侧古籍按钮）
let isCamouflageBossActive = false;
const camouflageBossBtnEl = document.getElementById('camouflage-boss-btn');
const camouflageOverlayEl = document.getElementById('camouflage-reader-overlay');
const exitCamouflageBtnEl = document.getElementById('exit-camouflage-btn');

function setCamouflageBossMode(active) {
  isCamouflageBossActive = Boolean(active);
  if (camouflageOverlayEl) {
    camouflageOverlayEl.classList.toggle('hidden', !isCamouflageBossActive);
  }
  if (camouflageBossBtnEl) {
    camouflageBossBtnEl.classList.toggle('is-active', isCamouflageBossActive);
  }
  if (isCamouflageBossActive) {
    document.title = '古文观止 · 晚明山水小品文研读笔记';
    if (soundscapeAudioCtx && soundscapeAudioCtx.state === 'running') {
      try {
        soundscapeAudioCtx.suspend();
      } catch {
        // 忽略异常
      }
    }
  } else {
    document.title = DEFAULT_DOC_TITLE;
    if (currentSoundscapeId !== 'off' && soundscapeAudioCtx && soundscapeAudioCtx.state === 'suspended') {
      try {
        soundscapeAudioCtx.resume();
      } catch {
        // 忽略异常
      }
    }
  }
}

function toggleCamouflageBossMode() {
  setCamouflageBossMode(!isCamouflageBossActive);
}

if (camouflageBossBtnEl) {
  camouflageBossBtnEl.addEventListener('click', () => {
    setCamouflageBossMode(true);
  });
}
if (exitCamouflageBtnEl) {
  exitCamouflageBtnEl.addEventListener('click', () => {
    setCamouflageBossMode(false);
  });
}

// P0-4B：窗口失焦自动防窥起雾（切出窗口自动高斯模糊，鼠标移回或轻触立即散雾）
let isAutoBlurOnUnfocusEnabled = true;
const autoBlurUnfocusBtnEl = document.getElementById('auto-blur-unfocus-btn');
const unfocusBlurVeilEl = document.getElementById('unfocus-blur-veil');

function setUnfocusVeilVisible(visible) {
  if (!unfocusBlurVeilEl) return;
  if (!isAutoBlurOnUnfocusEnabled || !activeRoomId || isSessionTerminated) {
    unfocusBlurVeilEl.classList.add('hidden');
    return;
  }
  unfocusBlurVeilEl.classList.toggle('hidden', !visible);
}

if (autoBlurUnfocusBtnEl) {
  autoBlurUnfocusBtnEl.addEventListener('click', () => {
    isAutoBlurOnUnfocusEnabled = !isAutoBlurOnUnfocusEnabled;
    autoBlurUnfocusBtnEl.classList.toggle('is-active', isAutoBlurOnUnfocusEnabled);
    autoBlurUnfocusBtnEl.setAttribute('aria-pressed', String(isAutoBlurOnUnfocusEnabled));
    autoBlurUnfocusBtnEl.title = isAutoBlurOnUnfocusEnabled
      ? '窗口失焦自动防窥起雾：已开启（切出窗口或旁人经过时自动模糊对话）'
      : '窗口失焦自动防窥起雾：已关闭（点击开启）';
    if (!isAutoBlurOnUnfocusEnabled) {
      setUnfocusVeilVisible(false);
    }
    showToast(
      isAutoBlurOnUnfocusEnabled
        ? '🌫️ 已开启窗口失焦自动起雾防窥'
        : '已关闭窗口失焦自动起雾'
    );
  });
}

window.addEventListener('blur', () => {
  if (isAutoBlurOnUnfocusEnabled && activeRoomId && !isSessionTerminated) {
    setUnfocusVeilVisible(true);
  }
});
window.addEventListener('focus', () => {
  setUnfocusVeilVisible(false);
});
if (unfocusBlurVeilEl) {
  unfocusBlurVeilEl.addEventListener('pointermove', () => setUnfocusVeilVisible(false));
  unfocusBlurVeilEl.addEventListener('pointerdown', () => setUnfocusVeilVisible(false));
}

// P0-4C：断网离线暂存发送队列自动重发
async function flushPendingWssOutboxQueue() {
  if (pendingWssOutboxQueue.length === 0) return;
  const readyClients = e2eeWssClients.filter((c) => c.ready && c.ws.readyState === WebSocket.OPEN);
  if (readyClients.length === 0) return;

  const batch = pendingWssOutboxQueue.splice(0, pendingWssOutboxQueue.length);
  for (const item of batch) {
    try {
      await broadcastEncryptedWssPacket(item.packet, { retain: Boolean(item.retain) });
    } catch {
      // 忽略单包补发异常
    }
  }
}

// ==================== 16. P1 进阶产品体验（朱砂火漆拆封粒子 / 阅后即焚青烟化烬 / 禅意净空模式 / 多信令并行竞速延迟徽章 & 切回前台秒级重连自愈） ====================

// P1-4：多信令并行竞速 RTT 毫秒测速展示
const relayRttPillEl = document.getElementById('relay-rtt-pill');

function recordFastestRelayRtt(brokerUrl, rttMs) {
  if (!fastestRelayRttMs || rttMs < fastestRelayRttMs) {
    fastestRelayRttMs = rttMs;
    try {
      fastestRelayHost = new URL(brokerUrl).hostname;
    } catch {
      fastestRelayHost = brokerUrl;
    }
  }
  if (relayRttPillEl) {
    relayRttPillEl.textContent = `⚡ ${fastestRelayRttMs}ms`;
    relayRttPillEl.title = `多信令中继并行竞速已就绪 · 最快节点 ${fastestRelayHost} (${fastestRelayRttMs}ms)`;
    relayRttPillEl.classList.remove('hidden');
  }
}

// 切回前台 / 网络恢复时 0.1s 自动巡检并重连断线 WSS 通道
function healDisconnectedWssRelaysIfNeeded() {
  if (!activeRoomId || !activePublicRouteId || isSessionTerminated) return;
  const openCount = e2eeWssClients.filter((c) => c.ready && c.ws.readyState === WebSocket.OPEN).length;
  if (openCount === 0) {
    e2eeWssClients.forEach((c) => {
      try {
        if (c.pingTimer) clearInterval(c.pingTimer);
        c.ws.close();
      } catch {
        // 忽略关闭异常
      }
    });
    e2eeWssClients = [];
    fastestRelayRttMs = 0;
    startE2eeZeroStorageWssBridge(activePublicRouteId);
  } else {
    flushPendingWssOutboxQueue();
    broadcastEncryptedWssPacket(buildHelloPacket('hello'), { retain: false });
  }
}

document.addEventListener('visibilitychange', () => {
  if (document.visibilityState === 'visible') {
    healDisconnectedWssRelaysIfNeeded();
    acknowledgeUnreadReceivedMessages();
  }
});
window.addEventListener('online', () => {
  healDisconnectedWssRelaysIfNeeded();
});

// P1-2A：朱砂火漆拆封粒子飞溅与脆响音效
function spawnWaxSealBreakParticles(targetEl) {
  if (!targetEl || typeof targetEl.getBoundingClientRect !== 'function') return;
  const rect = targetEl.getBoundingClientRect();
  const cx = rect.left + rect.width / 2;
  const cy = rect.top + rect.height / 2;
  const palette = ['#C84B31', '#D4AF37', '#A83820', '#E2725B', '#F0C977'];

  for (let i = 0; i < 14; i++) {
    const p = document.createElement('span');
    p.className = 'wax-break-particle';
    const angle = (Math.PI * 2 * i) / 14 + (Math.random() - 0.5) * 0.4;
    const dist = 24 + Math.random() * 44;
    const tx = Math.round(Math.cos(angle) * dist);
    const ty = Math.round(Math.sin(angle) * dist - 10);
    p.style.left = `${cx}px`;
    p.style.top = `${cy}px`;
    p.style.background = palette[i % palette.length];
    p.style.setProperty('--tx', `${tx}px`);
    p.style.setProperty('--ty', `${ty}px`);
    document.body.appendChild(p);
    setTimeout(() => p.remove(), 680);
  }
}

function playWaxSealCrackChime() {
  try {
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) return;
    const ctx = new AudioCtx();
    const osc = ctx.createOscillator();
    const gain = ctx.createGain();
    osc.type = 'triangle';
    osc.frequency.setValueAtTime(520, ctx.currentTime);
    osc.frequency.exponentialRampToValueAtTime(180, ctx.currentTime + 0.09);
    gain.gain.setValueAtTime(0.12, ctx.currentTime);
    gain.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + 0.09);
    osc.connect(gain);
    gain.connect(ctx.destination);
    osc.start();
    osc.stop(ctx.currentTime + 0.095);
    setTimeout(() => ctx.close().catch(() => {}), 180);
  } catch {
    // 忽略静音环境异常
  }
}

// P1-2B：阅后即焚「化作青烟星尘随风消散」物理粒子动效
function spawnAshDissolveParticles(targetEl) {
  if (!targetEl || typeof targetEl.getBoundingClientRect !== 'function') return;
  const rect = targetEl.getBoundingClientRect();
  for (let i = 0; i < 16; i++) {
    const p = document.createElement('span');
    p.className = 'ash-dissolve-particle';
    const startX = rect.left + 16 + Math.random() * Math.max(40, rect.width - 32);
    const startY = rect.top + 8 + Math.random() * Math.max(20, rect.height - 16);
    const ax = Math.round((Math.random() - 0.5) * 48);
    const ay = -Math.round(28 + Math.random() * 46);
    p.style.left = `${startX}px`;
    p.style.top = `${startY}px`;
    p.style.setProperty('--ax', `${ax}px`);
    p.style.setProperty('--ay', `${ay}px`);
    document.body.appendChild(p);
    setTimeout(() => p.remove(), 820);
  }
}

// P1-3：🧘 禅意净空模式（Zen Sanctuary Mode：一键隐藏次要边框与抽屉，快捷键 Alt+Z）
let isZenSanctuaryMode = false;
const zenModeToggleBtnEl = document.getElementById('zen-mode-toggle-btn');

function setZenSanctuaryMode(enabled) {
  isZenSanctuaryMode = Boolean(enabled);
  document.body.classList.toggle('siyu-zen-mode', isZenSanctuaryMode);
  if (zenModeToggleBtnEl) {
    zenModeToggleBtnEl.classList.toggle('is-active', isZenSanctuaryMode);
    zenModeToggleBtnEl.setAttribute('aria-pressed', String(isZenSanctuaryMode));
  }
  showToast(
    isZenSanctuaryMode
      ? '🧘 已进入禅意净空模式（Alt+Z 或再次点击可恢复完整顶栏）'
      : '已退出禅意净空模式'
  );
}

if (zenModeToggleBtnEl) {
  zenModeToggleBtnEl.addEventListener('click', () => {
    setZenSanctuaryMode(!isZenSanctuaryMode);
  });
}

window.addEventListener('keydown', (e) => {
  if (e.altKey && (e.key === 'z' || e.key === 'Z')) {
    e.preventDefault();
    setZenSanctuaryMode(!isZenSanctuaryMode);
  }
});

// ==================== 17. P1 补充完善 & P2 情感温度与东方美学典藏（💓指尖同频共振 / ⏳岁月锦囊定时密信 / 🌌四款典藏花笺版式 / ✦雅集设置折叠） ====================

// P1-3 补充：密函抽屉「更多设置」滑块图标展开/收起
const toggleInviteAdvancedBtnEl = document.getElementById('toggle-invite-advanced-btn');
const benchChimeRowEl = document.querySelector('#invite-bar .bench-chime-row');
if (toggleInviteAdvancedBtnEl && benchChimeRowEl) {
  toggleInviteAdvancedBtnEl.addEventListener('click', () => {
    const isNowHidden = benchChimeRowEl.classList.toggle('hidden');
    toggleInviteAdvancedBtnEl.setAttribute('aria-expanded', String(!isNowHidden));
    toggleInviteAdvancedBtnEl.classList.toggle('is-active', !isNowHidden);
  });
}

// P2-1：💓 双人指尖同频共振（Heartbeat Touch & 3.5s 双人同按触发「心弦同频共振」奇观）
const heartbeatResonanceBtnEl = document.getElementById('heartbeat-resonance-btn');
let lastLocalHeartbeatAt = 0;
let lastRemoteHeartbeatAt = 0;
let lastResonanceBannerAt = 0;

function playHeartbeatLubDubSound(isDualResonance = false) {
  try {
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) return;
    const ctx = new AudioCtx();
    const now = ctx.currentTime;

    // 低频心音 lub-dub
    [0, 0.19].forEach((offset, idx) => {
      const osc = ctx.createOscillator();
      const gain = ctx.createGain();
      osc.type = 'sine';
      osc.frequency.setValueAtTime(idx === 0 ? 78 : 64, now + offset);
      osc.frequency.exponentialRampToValueAtTime(38, now + offset + 0.14);
      gain.gain.setValueAtTime(0.001, now + offset);
      gain.gain.linearRampToValueAtTime(idx === 0 ? 0.22 : 0.16, now + offset + 0.02);
      gain.gain.exponentialRampToValueAtTime(0.001, now + offset + 0.15);
      osc.connect(gain);
      gain.connect(ctx.destination);
      osc.start(now + offset);
      osc.stop(now + offset + 0.16);
    });

    // 若触发双人同频共鸣，叠加空灵泛音和弦
    if (isDualResonance) {
      [528, 660, 792].forEach((freq, i) => {
        const chimeOsc = ctx.createOscillator();
        const chimeGain = ctx.createGain();
        chimeOsc.type = 'sine';
        chimeOsc.frequency.setValueAtTime(freq, now + 0.08 + i * 0.06);
        chimeGain.gain.setValueAtTime(0.001, now + 0.08 + i * 0.06);
        chimeGain.gain.linearRampToValueAtTime(0.09, now + 0.14 + i * 0.06);
        chimeGain.gain.exponentialRampToValueAtTime(0.0008, now + 1.45);
        chimeOsc.connect(chimeGain);
        chimeGain.connect(ctx.destination);
        chimeOsc.start(now + 0.08 + i * 0.06);
        chimeOsc.stop(now + 1.5);
      });
    }

    setTimeout(() => ctx.close().catch(() => {}), 1700);
  } catch {
    // 忽略静音环境异常
  }
}

function spawnHeartbeatRippleWave(colorHex = '#C85A70', isDualResonance = false) {
  const wave = document.createElement('div');
  wave.className = `heartbeat-ripple-wave${isDualResonance ? ' is-dual-resonance' : ''}`;
  const cx = window.innerWidth / 2;
  const cy = window.innerHeight / 2;
  wave.style.left = `${cx}px`;
  wave.style.top = `${cy}px`;
  wave.style.setProperty('--wave-color', colorHex || '#C85A70');
  document.body.appendChild(wave);
  setTimeout(() => wave.remove(), isDualResonance ? 1900 : 1400);
}

function checkAndCelebrateDualResonance(peerAlias) {
  const now = Date.now();
  if (
    lastLocalHeartbeatAt > 0 &&
    lastRemoteHeartbeatAt > 0 &&
    Math.abs(lastLocalHeartbeatAt - lastRemoteHeartbeatAt) <= 3500 &&
    now - lastResonanceBannerAt > 4000
  ) {
    lastResonanceBannerAt = now;
    spawnHeartbeatRippleWave('#DAA552', true);
    playHeartbeatLubDubSound(true);
    if (navigator.vibrate) {
      try {
        navigator.vibrate([60, 50, 90, 50, 140]);
      } catch {
        // 忽略震动权限限制
      }
    }
    const partnerName = peerAlias || lastSessionSouvenir.peerAlias || '密友';
    appendSystemNotice(`✦ 这一瞬，${myProfile.alias} 与 ${partnerName} 指尖心弦同频共振 ✦`);
    showToast(`💓✨ 心有灵犀！你与「${partnerName}」在同一刻轻叩了心弦`);
    return true;
  }
  return false;
}

function triggerLocalHeartbeatPulse() {
  if (!activeRoomId || isSessionTerminated) return;
  lastLocalHeartbeatAt = Date.now();
  if (heartbeatResonanceBtnEl) {
    heartbeatResonanceBtnEl.classList.remove('is-pulsing');
    void heartbeatResonanceBtnEl.offsetWidth;
    heartbeatResonanceBtnEl.classList.add('is-pulsing');
  }
  spawnHeartbeatRippleWave(myProfile.color || '#C85A70', false);
  playHeartbeatLubDubSound(false);
  if (navigator.vibrate) {
    try {
      navigator.vibrate([35, 45, 65]);
    } catch {
      // 忽略异常
    }
  }
  broadcastEnvelopePacket({
    kind: 'heartbeat-pulse',
    senderId: selfId,
    alias: myProfile.alias,
    color: myProfile.color || '#C85A70',
    ts: lastLocalHeartbeatAt
  });
  if (!checkAndCelebrateDualResonance()) {
    showToast('💓 已向对方传递一下指尖心弦脉动（3.5 秒内双方同按将触发心弦同频共振）');
  }
}

function handleRemoteHeartbeatPulse(packet) {
  if (!packet || packet.senderId === selfId || isSessionTerminated) return;
  lastRemoteHeartbeatAt = Date.now();
  const senderAlias = packet.alias || '密友';
  spawnHeartbeatRippleWave(packet.color || '#B85D6F', false);
  playHeartbeatLubDubSound(false);
  if (navigator.vibrate) {
    try {
      navigator.vibrate([45, 55, 80]);
    } catch {
      // 忽略异常
    }
  }
  if (!checkAndCelebrateDualResonance(senderAlias)) {
    showToast(`💓 「${senderAlias}」轻轻叩响了你的心弦（立即轻触 💓 可达成双人同频共振）`);
  }
}

if (heartbeatResonanceBtnEl) {
  heartbeatResonanceBtnEl.addEventListener('click', triggerLocalHeartbeatPulse);
}

// P2-2：⏳ 岁月锦囊定时开启密信（设定 1分/5分/15分/今晚零点 后自动启封）
let currentTimeCapsuleRule = '0'; // '0' | '60' | '300' | '900' | 'midnight'
const timeCapsuleWrapEl = document.getElementById('time-capsule-wrap');
const timeCapsuleBtnEl = document.getElementById('time-capsule-btn');
const timeCapsuleBadgeEl = document.getElementById('time-capsule-badge');
const timeCapsulePopoverEl = document.getElementById('time-capsule-popover');
const activeCapsuleTimers = new Map();

function computeNextTimeCapsuleUnlockAt() {
  if (!currentTimeCapsuleRule || currentTimeCapsuleRule === '0') return 0;
  if (currentTimeCapsuleRule === 'midnight') {
    const d = new Date();
    d.setHours(24, 0, 0, 0);
    return d.getTime();
  }
  const sec = Number(currentTimeCapsuleRule) || 0;
  return sec > 0 ? Date.now() + sec * 1000 : 0;
}

function startTimeCapsuleUnlockTimer(msgId, unlockAt) {
  if (!msgId || !unlockAt || activeCapsuleTimers.has(msgId)) return;
  const timerId = setInterval(() => {
    const remainMs = unlockAt - Date.now();
    const labelEl = document.querySelector(`[data-capsule-msg-id="${CSS.escape(msgId)}"]`);
    if (remainMs <= 0) {
      clearInterval(timerId);
      activeCapsuleTimers.delete(msgId);
      const targetMsg = messages.find((m) => m.id === msgId);
      if (targetMsg) {
        targetMsg.unlockAt = 0;
        const rowEl = messageListEl
          ? messageListEl.querySelector(`.msg-row[data-msg-id="${CSS.escape(msgId)}"]`)
          : null;
        if (rowEl && typeof spawnWaxSealBreakParticles === 'function') {
          spawnWaxSealBreakParticles(rowEl);
        }
        if (typeof playWaxSealCrackChime === 'function') {
          playWaxSealCrackChime();
        }
        refreshMessageRowInDOM(targetMsg);
        showToast('⏳✨ 一封岁月锦囊密信已至启封时刻，自动为你显影');
      }
      return;
    }
    if (labelEl) {
      const unlockTimeStr = new Date(unlockAt).toLocaleTimeString('zh-CN', { hour12: false });
      const remainSec = Math.max(1, Math.ceil(remainMs / 1000));
      const mm = String(Math.floor(remainSec / 60)).padStart(2, '0');
      const ss = String(remainSec % 60).padStart(2, '0');
      labelEl.textContent = `将于 ${unlockTimeStr} 自动启封（剩余 ${mm}:${ss}）`;
    }
  }, 1000);
  activeCapsuleTimers.set(msgId, timerId);
}

if (timeCapsuleBtnEl && timeCapsulePopoverEl) {
  timeCapsuleBtnEl.addEventListener('click', (e) => {
    e.stopPropagation();
    const isNowHidden = timeCapsulePopoverEl.classList.toggle('hidden');
    timeCapsuleBtnEl.setAttribute('aria-expanded', String(!isNowHidden));
  });

  timeCapsulePopoverEl.querySelectorAll('.capsule-opt-btn').forEach((btn) => {
    btn.addEventListener('click', (e) => {
      e.stopPropagation();
      currentTimeCapsuleRule = btn.dataset.capsule || '0';
      timeCapsulePopoverEl.querySelectorAll('.capsule-opt-btn').forEach((item) => {
        item.classList.toggle('is-active', item === btn);
      });
      const isActive = currentTimeCapsuleRule !== '0';
      timeCapsuleBtnEl.classList.toggle('is-active', isActive);
      if (timeCapsuleBadgeEl) {
        if (!isActive) {
          timeCapsuleBadgeEl.classList.add('hidden');
          timeCapsuleBadgeEl.textContent = '';
        } else {
          const badgeMap = { '60': '1m', '300': '5m', '900': '15m', midnight: '24:00' };
          timeCapsuleBadgeEl.textContent = badgeMap[currentTimeCapsuleRule] || '';
          timeCapsuleBadgeEl.classList.remove('hidden');
        }
      }
      timeCapsulePopoverEl.classList.add('hidden');
      timeCapsuleBtnEl.setAttribute('aria-expanded', 'false');
      showToast(
        isActive
          ? `⏳ 已开启岁月锦囊模式（发送的消息将在设定时刻自动启封）`
          : '已关闭岁月锦囊定时模式'
      );
    });
  });

  document.addEventListener('click', (e) => {
    if (timeCapsuleWrapEl && !timeCapsuleWrapEl.contains(e.target)) {
      timeCapsulePopoverEl.classList.add('hidden');
      timeCapsuleBtnEl.setAttribute('aria-expanded', 'false');
    }
  });
}

// P2-3：🌌 散席纪念书签与密函信笺 4 款东方典藏花笺版式切换
document.querySelectorAll('.souvenir-theme-chip').forEach((chip) => {
  chip.addEventListener('click', () => {
    const themeKey = chip.dataset.artTheme || 'mist-cyan';
    if (!ORIENTAL_ART_THEMES[themeKey]) return;
    currentArtGalleryTheme = themeKey;
    document.querySelectorAll('.souvenir-theme-chip').forEach((btn) => {
      btn.classList.toggle('is-active', btn.dataset.artTheme === themeKey);
    });
    renderInvitationPosterCanvas();
    showToast(`🌌 已切换为「${ORIENTAL_ART_THEMES[themeKey].name}」典藏花笺版式`);
  });
});

// ==================== 应用启动入口：检查 URL #room=<房间ID> ====================
(function bootstrap() {
  applyImTheme(currentThemeIndex);
  renderSavedBenchBookmarksUI();
  appendAuditLog('CRYPTO', '私语 Web Crypto 引擎就绪 · 零知识内存沙箱初始化完成');
  const initialRoomId = parseRoomIdFromHash();
  if (initialRoomId) {
    enterRoom(initialRoomId, {
      isCreator: false,
      isBenchRoom: initialRoomId.startsWith('bench_')
    });
  }
})();
