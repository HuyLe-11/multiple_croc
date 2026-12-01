import {
  GroupSyncClient,
  createEmptyRoomState,
  normalizeSlot,
  countActiveRelays,
} from "./supabase-hub.js";

// ============================================================================
// APPLICATION STATE
// ============================================================================
const state = {
  config: null,
  binaries: null,
  inviteToken: "",
  schemaSQL: "",
  sendInspection: { items: [], validCount: 0, invalidCount: 0, totalBytes: 0, totalHuman: "0 B" },
  receiveInspection: { partials: [], recentFiles: [], exists: false, writable: false },
  roomState: createEmptyRoomState(),
  peers: [],
  processes: new Map(), // id -> ProcessSnapshot
  selectedProcId: "",
  transferParticipants: new Map(), // transferId -> Map<clientId, statusObj>
  activeSendTransferId: "",
  activeReceiveContext: null, // { transferId, roomCode, senderName }
  probeCache: { relayA: null, relayB: null },
};

const $ = (id) => document.getElementById(id);

function toast(msg, kind = "info") {
  const wrap = $("toastContainer");
  const el = document.createElement("div");
  el.className = "toast";
  if (kind === "error") el.style.borderColor = "var(--red)";
  if (kind === "success") el.style.borderColor = "var(--green)";
  el.textContent = msg;
  wrap.appendChild(el);
  setTimeout(() => el.remove(), 4200);
}

async function api(path, method = "GET", body = undefined) {
  const opts = { method, headers: {} };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const resp = await fetch(path, opts);
  const data = await resp.json();
  if (!resp.ok || data.ok === false) {
    throw new Error(data.error || `HTTP ${resp.status}`);
  }
  return data;
}

function randomRoomCode(prefix = "phien") {
  const rand = Math.random().toString(36).slice(2, 8);
  return `${prefix}-${rand}`;
}

function formatTime(isoOrMs) {
  if (!isoOrMs) return "";
  const d = new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleTimeString("vi-VN", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

async function copyText(text, label = "Đã copy") {
  if (!text) return;
  try {
    await navigator.clipboard.writeText(text);
    toast(`${label}: ${text.length > 48 ? text.slice(0, 48) + "..." : text}`, "success");
  } catch (_) {
    toast("Không thể truy cập clipboard trình duyệt", "error");
  }
}

// ============================================================================
// SUPABASE GROUP SYNC CLIENT INSTANCE
// ============================================================================
const syncClient = new GroupSyncClient({
  onStatus: ({ mode, label }) => {
    const pill = $("syncStatusPill");
    const dot = $("syncStatusDot");
    const txt = $("syncStatusText");
    txt.textContent = label;
    pill.className = "pill";
    dot.className = "dot";
    if (mode === "supabase-db" || mode === "supabase-realtime" || mode === "supabase-native") {
      pill.classList.add("green");
      dot.classList.add("green");
    } else if (mode === "error") {
      pill.classList.add("red");
      dot.classList.add("red");
    } else {
      pill.classList.add("amber");
      dot.classList.add("amber");
    }
  },
  onPeers: (peers) => {
    state.peers = peers;
    renderPeers();
    renderRelaySlots();
  },
  onRoomState: (rs) => {
    const prevA = state.roomState.relay_a?.url;
    const prevB = state.roomState.relay_b?.url;
    state.roomState = rs;
    renderRelaySlots();
    renderCredentialsBar();
    schedulePreviewRefresh();
    if (rs.relay_a?.url !== prevA || rs.relay_b?.url !== prevB) {
      runProbeSilent();
    }
  },
  onMessage: (item) => {
    appendChatItemToDOM(item);
  },
  onMessagesBatch: (items) => {
    $("chatFeed").innerHTML = "";
    for (const item of items) {
      appendChatItemToDOM(item, false);
    }
    scrollChatToBottom();
  },
  onTransferParticipant: (ev) => {
    if (!ev || !ev.transferId || !ev.clientId) return;
    if (!state.transferParticipants.has(ev.transferId)) {
      state.transferParticipants.set(ev.transferId, new Map());
    }
    state.transferParticipants.get(ev.transferId).set(ev.clientId, ev);
    updateTransferCardParticipantsDOM(ev.transferId);
  },
});

// ============================================================================
// RENDERING: ONLINE PEERS & STRICT 2-RELAY CLUSTER
// ============================================================================
function isPeerOnline(clientId) {
  if (!clientId) return false;
  return state.peers.some((p) => p.clientId === clientId);
}

function renderPeers() {
  const list = $("peersList");
  list.innerHTML = "";
  const peers = state.peers.length > 0 ? state.peers : [
    {
      clientId: state.config?.clientId,
      displayName: state.config?.displayName || "Bạn",
      os: state.binaries?.os || "",
      statusText: "Sẵn sàng",
    },
  ];
  $("onlineCount").textContent = String(peers.length);
  const othersCount = Math.max(1, peers.filter((p) => p.clientId !== state.config?.clientId).length);
  $("otherOnlineCount").textContent = String(othersCount);

  for (const p of peers) {
    const row = document.createElement("div");
    row.className = "peer-item";

    const left = document.createElement("div");
    left.className = "peer-name";
    const dot = document.createElement("span");
    dot.className = "dot green";
    const nameSpan = document.createElement("span");
    nameSpan.textContent = p.displayName || p.clientId;
    left.append(dot, nameSpan);

    if (p.clientId === state.config?.clientId) {
      const meTag = document.createElement("span");
      meTag.className = "tag me";
      meTag.textContent = "Bạn";
      left.appendChild(meTag);
    }
    if (p.os) {
      const osTag = document.createElement("span");
      osTag.className = "tag";
      osTag.textContent = p.os;
      left.appendChild(osTag);
    }

    const right = document.createElement("span");
    right.className = "subtext";
    right.textContent = p.statusText || "Sẵn sàng";

    row.append(left, right);
    list.appendChild(row);
  }
}

function renderRelaySlots() {
  const activeCount = countActiveRelays(state.roomState);
  $("relayCapCount").textContent = `${activeCount}/2`;
  $("relayLimitBanner").textContent =
    activeCount >= 2 ? "🔒 2/2 Đã đầy (Tối đa)" : `${activeCount} / 2 Đang bật`;

  renderSingleRelaySlot("a", "slotCardA", "slotBadgeA", "slotOwnerA", "slotUrlA", "slotDirectA", "probeResultA", "slotActionsA");
  renderSingleRelaySlot("b", "slotCardB", "slotBadgeB", "slotOwnerB", "slotUrlB", null, "probeResultB", "slotActionsB");

  // Auto-toggle dual-relay checkbox hint based on Relay B availability
  const slotB = normalizeSlot(state.roomState.relay_b);
  if (!slotB.active) {
    $("chkSendDualRelay").checked = false;
  } else if (normalizeSlot(state.roomState.relay_a).active) {
    $("chkSendDualRelay").checked = true;
  }
}

function renderSingleRelaySlot(slotLetter, cardId, badgeId, ownerIdEl, urlId, directId, probeId, actionsId) {
  const key = slotLetter === "b" ? "relay_b" : "relay_a";
  const slot = normalizeSlot(state.roomState[key]);
  const myId = state.config?.clientId;
  const isMine = slot.active && slot.ownerId === myId;
  const ownerOnline = !slot.ownerId || isPeerOnline(slot.ownerId);
  const localProcRunning = isLocalProcessRunning(`relay-${slotLetter}`);

  const card = $(cardId);
  card.classList.toggle("active", slot.active);

  const badge = $(badgeId);
  if (slot.active) {
    badge.textContent = "Đang hoạt động";
    badge.style.background = "var(--green-soft)";
    badge.style.color = "#6ee7b7";
  } else {
    badge.textContent = "Trống";
    badge.style.background = "";
    badge.style.color = "";
  }

  const ownerEl = $(ownerIdEl);
  if (slot.active) {
    ownerEl.textContent = `Quản lý bởi: ${slot.ownerName || "Thành viên nhóm"}${
      isMine ? " (Máy bạn)" : ownerOnline ? "" : " — [Đang Offline]"
    }`;
  } else {
    ownerEl.textContent = "Slot trống — có thể khởi tạo hoặc nhập URL";
  }

  const displayAddr = slot.url || slot.directAddr || `(Chưa có URL Relay ${slotLetter.toUpperCase()})`;
  const urlEl = $(urlId);
  urlEl.textContent = displayAddr;

  if (directId) {
    const dirEl = $(directId);
    if (slot.directAddr && slot.url && slot.directAddr !== slot.url) {
      dirEl.textContent = `Direct LAN/IP: ${slot.directAddr}`;
      dirEl.classList.remove("hidden");
    } else {
      dirEl.classList.add("hidden");
    }
  }

  // Probe status
  const probeEl = $(probeId);
  const pInfo = slotLetter === "a" ? state.probeCache.relayA : state.probeCache.relayB;
  if (!slot.active && !slot.url && !slot.directAddr) {
    probeEl.textContent = "Chưa cấu hình";
    probeEl.style.color = "var(--text-dim)";
  } else if (!pInfo) {
    probeEl.textContent = "Đang chờ đo...";
    probeEl.style.color = "var(--text-muted)";
  } else if (pInfo.reachable) {
    probeEl.textContent = `🟢 ${pInfo.rttMs} ms (${pInfo.protocol})`;
    probeEl.style.color = "#6ee7b7";
  } else {
    probeEl.textContent = `🔴 Lỗi (${pInfo.detail || "Không thông"})`;
    probeEl.style.color = "#fca5a5";
  }

  // Action buttons enforcing 2-relay limit & ownership
  const actions = $(actionsId);
  actions.innerHTML = "";

  if (slot.active && (slot.url || slot.directAddr)) {
    const btnCopy = document.createElement("button");
    btnCopy.className = "btn sm";
    btnCopy.textContent = "📋 Copy URL";
    btnCopy.onclick = () => copyText(slot.url || slot.directAddr, `URL Relay ${slotLetter.toUpperCase()}`);
    actions.appendChild(btnCopy);
  }

  if (!slot.active || isMine) {
    if (!localProcRunning) {
      const btnStartLocal = document.createElement("button");
      btnStartLocal.className = "btn primary sm";
      btnStartLocal.textContent = `🚀 Bật Relay ${slotLetter.toUpperCase()} trên máy tôi`;
      btnStartLocal.onclick = () => startLocalRelayForSlot(slotLetter);
      actions.appendChild(btnStartLocal);
    } else {
      const btnStopLocal = document.createElement("button");
      btnStopLocal.className = "btn danger sm";
      btnStopLocal.textContent = `⏹ Tắt Relay ${slotLetter.toUpperCase()} (Local)`;
      btnStopLocal.onclick = () => stopLocalRelayForSlot(slotLetter);
      actions.appendChild(btnStopLocal);
    }

    const btnManual = document.createElement("button");
    btnManual.className = "btn sm";
    btnManual.textContent = "✏️ Nhập URL";
    btnManual.onclick = () => openManualSlotEditor(slotLetter, slot);
    actions.appendChild(btnManual);

    if (slot.active && !localProcRunning) {
      const btnRelease = document.createElement("button");
      btnRelease.className = "btn danger sm";
      btnRelease.textContent = "Giải phóng Slot";
      btnRelease.onclick = () => releaseRelaySlot(slotLetter, false);
      actions.appendChild(btnRelease);
    }
  } else {
    // Owned by another member -> locked! (Unless that member went offline)
    const lockNote = document.createElement("span");
    lockNote.className = "subtext";
    lockNote.textContent = `🔒 Đang giữ bởi ${slot.ownerName}`;
    actions.appendChild(lockNote);

    if (!ownerOnline) {
      const btnForce = document.createElement("button");
      btnForce.className = "btn warning sm";
      btnForce.textContent = "⚠️ Thu hồi Slot (Chủ Offline)";
      btnForce.onclick = () => releaseRelaySlot(slotLetter, true);
      actions.appendChild(btnForce);
    }
  }
}

function renderCredentialsBar() {
  if (document.activeElement !== $("sharedRelayPass")) {
    $("sharedRelayPass").value = state.roomState.relay_pass || state.config?.relayPass || "";
  }
  if (document.activeElement !== $("sharedRoomCode") && state.roomState.shared_code) {
    $("sharedRoomCode").value = state.roomState.shared_code;
  }
}

// ============================================================================
// RELAY ACTIONS (AUTO CLOUDFLARE TUNNEL + MANUAL + PROBE)
// ============================================================================
async function startLocalRelayForSlot(slotLetter) {
  const key = slotLetter === "b" ? "relay_b" : "relay_a";
  const current = normalizeSlot(state.roomState[key]);
  if (current.active && current.ownerId && current.ownerId !== state.config.clientId) {
    toast(`Slot Relay ${slotLetter.toUpperCase()} đang có người dùng! Hệ thống giới hạn tối đa 2 Relay.`, "error");
    return;
  }

  const pass = $("sharedRelayPass").value.trim() || state.config.relayPass;
  const useCF = $("chkUseCloudflare").checked;
  const otherSlot = normalizeSlot(slotLetter === "a" ? state.roomState.relay_b : state.roomState.relay_a);
  const peerURL = otherSlot.active ? otherSlot.url || otherSlot.directAddr : "";

  try {
    toast(`Đang khởi chạy croc relay ${slotLetter.toUpperCase()}${useCF ? " + Cloudflare Tunnel" : ""}...`);
    await syncClient.updatePresence({ statusText: `Đang mở Relay ${slotLetter.toUpperCase()}...` });
    const res = await api("/api/relay/start", "POST", {
      slot: slotLetter,
      relayPass: pass,
      peerUrl: peerURL,
      startCloudflare: useCF,
    });
    if (res.warning) {
      toast(res.warning, "error");
    }

    // If not using Cloudflare Tunnel, immediately publish LAN IP:Port!
    if (!useCF) {
      const lanIP = state.binaries?.lanIPs?.[0] || "127.0.0.1";
      const firstPort = (
        slotLetter === "a" ? state.config.localRelayAPorts : state.config.localRelayBPorts
      ).split(",")[0].trim() || (slotLetter === "a" ? "9009" : "9019");
      const addr = `${lanIP}:${firstPort}`;
      await publishRelayToGroup(slotLetter, addr, addr, "lan-tcp", pass);
    } else {
      toast("Đã bật Relay! Đang đợi cloudflared cấp URL wss://...trycloudflare.com/ws (khoảng 3-8 giây)");
    }
  } catch (err) {
    toast(err.message, "error");
  }
}

async function stopLocalRelayForSlot(slotLetter) {
  try {
    await api("/api/relay/stop", "POST", { slot: slotLetter });
    await releaseRelaySlot(slotLetter, true);
    await syncClient.updatePresence({ statusText: "Sẵn sàng" });
    toast(`Đã tắt Relay ${slotLetter.toUpperCase()} và giải phóng slot.`);
  } catch (err) {
    toast(err.message, "error");
  }
}

async function publishRelayToGroup(slotLetter, url, directAddr, mode, pass) {
  try {
    await syncClient.updateRelaySlot(
      slotLetter,
      {
        active: true,
        url,
        directAddr: directAddr || "",
        ownerId: state.config.clientId,
        ownerName: state.config.displayName,
        mode,
      },
      { relayPass: pass }
    );
    await syncClient.updatePresence({
      statusText: `Hosting Relay ${slotLetter.toUpperCase()}`,
    });
    await syncClient.sendMessage({
      kind: "relay_share",
      content: `Đã cập nhật Relay ${slotLetter.toUpperCase()}: ${url}`,
      payload: {
        slot: slotLetter.toUpperCase(),
        url,
        directAddr: directAddr || "",
        relayPass: pass,
        sharedCode: $("sharedRoomCode").value.trim(),
        mode,
      },
    });
    toast(`Đã đồng bộ URL Relay ${slotLetter.toUpperCase()} mới lên nhóm!`, "success");
    runProbeSilent();
  } catch (err) {
    toast(err.message, "error");
  }
}

async function releaseRelaySlot(slotLetter, forceOverride = false) {
  try {
    await syncClient.updateRelaySlot(slotLetter, {
      active: false,
      url: "",
      directAddr: "",
      ownerId: "",
      ownerName: "",
      mode: "",
      forceOverride,
    });
    await syncClient.sendMessage({
      kind: "system",
      content: `🔓 Slot Relay ${slotLetter.toUpperCase()} đã được giải phóng.`,
    });
  } catch (err) {
    toast(err.message, "error");
  }
}

function openManualSlotEditor(slotLetter, slot) {
  if (slotLetter === "a") {
    $("editUrlA").value = slot.url || "";
    $("editDirectA").value = slot.directAddr || "";
    $("slotEditorA").classList.remove("hidden");
  } else {
    $("editUrlB").value = slot.url || "";
    $("slotEditorB").classList.remove("hidden");
  }
}

async function runProbeSilent() {
  const addrA = state.roomState.relay_a?.url || state.roomState.relay_a?.directAddr || "";
  const addrB = state.roomState.relay_b?.url || state.roomState.relay_b?.directAddr || "";
  if (!addrA && !addrB) {
    state.probeCache = { relayA: null, relayB: null };
    renderRelaySlots();
    return;
  }
  try {
    const res = await api("/api/probe", "POST", {
      relayA: addrA,
      relayB: addrB,
      relayADirect: state.roomState.relay_a?.directAddr || "",
    });
    state.probeCache.relayA = addrA ? res.relayA : null;
    state.probeCache.relayB = addrB ? res.relayB : null;
    renderRelaySlots();
  } catch (_) {}
}

// ============================================================================
// CHAT FEED & INTERACTIVE CARDS (CONNECTION SHARE, 1->N OFFER, 1->1 RESUME)
// ============================================================================
function scrollChatToBottom() {
  const feed = $("chatFeed");
  feed.scrollTop = feed.scrollHeight;
}

function appendChatItemToDOM(item, autoScroll = true) {
  const feed = $("chatFeed");
  const isMine = item.sender_id === state.config?.clientId;
  const kind = item.kind || "chat";

  const row = document.createElement("div");
  row.className = "msg-row" + (isMine ? " mine" : "");
  if (kind !== "chat") {
    row.className = "msg-row wide";
  }

  const meta = document.createElement("div");
  meta.className = "msg-meta";
  meta.textContent = `${item.sender_name || "Thành viên"} • ${formatTime(item.created_at)}`;
  row.appendChild(meta);

  if (kind === "relay_share") {
    row.appendChild(buildRelayShareCard(item));
  } else if (kind === "transfer_offer") {
    row.appendChild(buildTransferOfferCard(item));
  } else if (kind === "resume_request") {
    row.appendChild(buildResumeRequestCard(item));
  } else {
    const bubble = document.createElement("div");
    bubble.className = "msg-bubble";
    if (kind === "system") {
      bubble.style.fontSize = "12px";
      bubble.style.color = "var(--text-muted)";
    }
    bubble.textContent = item.content;
    row.appendChild(bubble);
  }

  feed.appendChild(row);
  if (autoScroll) scrollChatToBottom();
}

function buildRelayShareCard(item) {
  const p = item.payload || {};
  const card = document.createElement("div");
  card.className = "event-card relay-card";

  const header = document.createElement("div");
  header.className = "section-header";
  header.innerHTML = `<div class="section-title">🔗 Thông tin Kết nối Mới ${
    p.slot ? `(Relay ${escapeHTML(p.slot)})` : ""
  }</div>`;
  card.appendChild(header);

  const grid = document.createElement("div");
  grid.className = "card-kv-grid";
  if (p.url) grid.appendChild(makeKV("URL Public / Relay", p.url));
  if (p.directAddr && p.directAddr !== p.url) grid.appendChild(makeKV("Địa chỉ Direct", p.directAddr));
  if (p.relayPass) grid.appendChild(makeKV("Relay Pass (--pass)", p.relayPass));
  if (p.sharedCode) grid.appendChild(makeKV("Mã phòng (CROC_SECRET)", p.sharedCode));
  card.appendChild(grid);

  const actions = document.createElement("div");
  actions.style.display = "flex";
  actions.style.gap = "6px";
  actions.style.flexWrap = "wrap";

  if (p.url) {
    const bCopy = document.createElement("button");
    bCopy.className = "btn sm";
    bCopy.textContent = "📋 Copy URL";
    bCopy.onclick = () => copyText(p.url, "URL");
    actions.appendChild(bCopy);
  }
  const bApply = document.createElement("button");
  bApply.className = "btn primary sm";
  bApply.textContent = "✅ Áp dụng Key / Mã phòng này cho máy tôi";
  bApply.onclick = () => {
    if (p.relayPass) $("sharedRelayPass").value = p.relayPass;
    if (p.sharedCode) {
      $("sharedRoomCode").value = p.sharedCode;
      $("manualRecvCode").value = p.sharedCode;
    }
    schedulePreviewRefresh();
    toast("Đã điền thông tin kết nối vào máy của bạn!", "success");
  };
  actions.appendChild(bApply);

  const bProbe = document.createElement("button");
  bProbe.className = "btn sm";
  bProbe.textContent = "🔍 Đo kết nối RTT";
  bProbe.onclick = () => runProbeSilent().then(() => toast("Đã cập nhật kết quả đo RTT ở cột trái"));
  actions.appendChild(bProbe);

  card.appendChild(actions);
  return card;
}

function buildTransferOfferCard(item) {
  const p = item.payload || {};
  const transferId = p.transferId || item.id;
  const isSenderMe = item.sender_id === state.config?.clientId;
  const isFanout = p.mode === "fanout";

  const card = document.createElement("div");
  card.className = "event-card transfer";
  card.dataset.transferId = transferId;

  const titleRow = document.createElement("div");
  titleRow.className = "section-header";
  const badgeText = isFanout
    ? `Fan-out 1 → ${p.receivers || "N"}`
    : p.isResume
    ? "Gửi bù Resume 1 → 1"
    : "Truyền 1 → 1";
  const relayMode = p.dualRelay ? `Dual-Relay (${p.chunkPolicy || "dynamic"})` : "Single-Relay";
  titleRow.innerHTML = `
    <div class="section-title">📦 Phiên Truyền File từ ${escapeHTML(item.sender_name)}</div>
    <div style="display:flex; gap:6px;">
      <span class="pill blue">${escapeHTML(badgeText)}</span>
      <span class="pill">${escapeHTML(relayMode)}</span>
    </div>
  `;
  card.appendChild(titleRow);

  const filesSummary = Array.isArray(p.files) && p.files.length > 0
    ? p.files.join(", ")
    : "Gói dữ liệu croc";
  const fileLine = document.createElement("div");
  fileLine.style.fontWeight = "600";
  fileLine.style.marginBottom = "4px";
  fileLine.textContent = `📄 ${filesSummary} (${p.totalHuman || ""})`;
  card.appendChild(fileLine);

  const grid = document.createElement("div");
  grid.className = "card-kv-grid";
  grid.appendChild(makeKV("Mã phòng (CROC_SECRET)", p.roomCode || ""));
  grid.appendChild(makeKV("Relay A (Primary)", p.relayA || ""));
  if (p.dualRelay && p.relayB) {
    grid.appendChild(makeKV("Relay B (Secondary)", p.relayB));
  }
  grid.appendChild(makeKV("Relay Pass", p.relayPass || ""));
  card.appendChild(grid);

  const partBox = document.createElement("div");
  partBox.className = "participants-box";
  partBox.id = `part-box-${transferId}`;
  card.appendChild(partBox);

  const actions = document.createElement("div");
  actions.style.display = "flex";
  actions.style.gap = "8px";
  actions.style.flexWrap = "wrap";
  actions.style.marginTop = "6px";

  if (!isSenderMe) {
    const btnRecv = document.createElement("button");
    btnRecv.className = "btn success sm";
    btnRecv.textContent = p.isResume
      ? "📥 Tiếp tục Nhận Bù (Resume 1→1) về thư mục của tôi"
      : "📥 Nhận ngay về Thư mục Nhận của tôi";
    btnRecv.onclick = () => triggerOneClickReceiveFromCard(p, item.sender_name, transferId);
    actions.appendChild(btnRecv);
  } else {
    const note = document.createElement("span");
    note.className = "subtext";
    note.textContent = "Bạn là người phát phiên này — đang chờ các thành viên bấm Nhận.";
    actions.appendChild(note);
  }

  const btnCopyCLI = document.createElement("button");
  btnCopyCLI.className = "btn sm";
  btnCopyCLI.textContent = "📋 Copy lệnh CLI Nhận";
  btnCopyCLI.onclick = async () => {
    try {
      const prev = await api("/api/transfer/preview", "POST", {
        receive: {
          roomCode: p.roomCode,
          relayA: p.relayA,
          relayPass: p.relayPass,
          fanout: isFanout,
          noLocal: Boolean(p.noLocal),
          receiveDirText: $("receiveDirInput").value.trim(),
        },
      });
      await copyText(prev.receivePreview, "Lệnh CLI nhận");
    } catch (err) {
      toast(err.message, "error");
    }
  };
  actions.appendChild(btnCopyCLI);

  card.appendChild(actions);
  setTimeout(() => updateTransferCardParticipantsDOM(transferId), 0);
  return card;
}

function updateTransferCardParticipantsDOM(transferId) {
  const box = document.getElementById(`part-box-${transferId}`);
  if (!box) return;
  const map = state.transferParticipants.get(transferId);
  if (!map || map.size === 0) {
    box.innerHTML = `<span class="subtext">Chưa có người nhận nào bấm tham gia.</span>`;
    return;
  }
  box.innerHTML = "";
  for (const ev of map.values()) {
    const pill = document.createElement("span");
    pill.className = "pill";
    let icon = "⏳";
    if (ev.status === "completed") {
      pill.classList.add("green");
      icon = "✅";
    } else if (ev.status === "kicked") {
      pill.classList.add("amber");
      icon = "⚠️";
    } else if (ev.status === "failed") {
      pill.classList.add("red");
      icon = "❌";
    } else {
      pill.classList.add("blue");
    }
    pill.textContent = `${icon} ${ev.displayName}: ${ev.detail || ev.status}`;
    box.appendChild(pill);
  }
}

function buildResumeRequestCard(item) {
  const p = item.payload || {};
  const card = document.createElement("div");
  card.className = "event-card resume-card";

  const header = document.createElement("div");
  header.className = "section-header";
  header.innerHTML = `
    <div class="section-title">⚠️ Yêu cầu Gửi Bù 1 → 1 (Resume sau khi bị Kick Fan-out)</div>
    <span class="pill amber">Đã lưu ${Number(p.percent || 0).toFixed(1)}%</span>
  `;
  card.appendChild(header);

  const desc = document.createElement("div");
  desc.style.marginBottom = "8px";
  desc.textContent = `${item.sender_name} có file dở dang "${p.targetName || ""}" (${Number(
    p.percent || 0
  ).toFixed(1)}% hoàn tất từ .crocmap) và đề xuất mã phòng gửi bù: ${p.resumeCode}`;
  card.appendChild(desc);

  const actions = document.createElement("div");
  actions.style.display = "flex";
  actions.style.gap = "8px";
  actions.style.flexWrap = "wrap";

  if (item.sender_id !== state.config?.clientId) {
    const btnSendResume = document.createElement("button");
    btnSendResume.className = "btn warning sm";
    btnSendResume.textContent = `⚡ Phát Bù 1 → 1 Ngay (Mã: ${p.resumeCode})`;
    btnSendResume.onclick = () => launchOneToOneResumeAsSender(p.resumeCode, item.sender_name);
    actions.appendChild(btnSendResume);
  } else {
    const btnWaitRecv = document.createElement("button");
    btnWaitRecv.className = "btn primary sm";
    btnWaitRecv.textContent = `📥 Bật Chờ Nhận 1 → 1 (Mã: ${p.resumeCode})`;
    btnWaitRecv.onclick = () => {
      const relayA = state.roomState.relay_a?.url || state.roomState.relay_a?.directAddr || "";
      triggerOneClickReceiveFromCard(
        {
          roomCode: p.resumeCode,
          relayA,
          relayPass: $("sharedRelayPass").value.trim() || state.config.relayPass,
          mode: "1to1",
          noLocal: state.config.noLocal,
          isResume: true,
        },
        "Sender",
        `resume-${p.resumeCode}`
      );
    };
    actions.appendChild(btnWaitRecv);
  }

  card.appendChild(actions);
  return card;
}

function makeKV(label, val) {
  const wrap = document.createElement("div");
  const l = document.createElement("div");
  l.className = "kv-label";
  l.textContent = label;
  const v = document.createElement("div");
  v.className = "kv-val";
  v.textContent = val || "—";
  wrap.append(l, v);
  return wrap;
}

function escapeHTML(str) {
  return String(str || "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

// ============================================================================
// TEXT PATH MANAGER & SEND / RECEIVE EXECUTION
// ============================================================================
function renderSendInspection() {
  const info = state.sendInspection || { items: [], validCount: 0, invalidCount: 0, totalHuman: "0 B" };
  $("sendTotalSize").textContent = info.totalHuman || "0 B";

  if (info.items.length === 0) {
    $("sendValidationSummary").textContent = "Chưa nhập địa chỉ file/thư mục gửi";
  } else if (info.invalidCount > 0) {
    $("sendValidationSummary").textContent = `⚠️ ${info.validCount} hợp lệ, ${info.invalidCount} lỗi đường dẫn`;
  } else {
    $("sendValidationSummary").textContent = `✅ ${info.validCount} mục sẵn sàng gửi`;
  }

  const list = $("sendPathsStatusList");
  list.innerHTML = "";
  for (const it of info.items) {
    const row = document.createElement("div");
    row.className = "path-check-item";
    const left = document.createElement("span");
    left.className = "mono";
    left.style.overflow = "hidden";
    left.style.textOverflow = "ellipsis";
    left.style.whiteSpace = "nowrap";
    left.textContent = `${it.exists ? (it.isDir ? "📁" : "📄") : "❌"} ${it.absPath || it.rawInput}`;
    const right = document.createElement("span");
    right.className = "subtext";
    right.textContent = it.exists
      ? it.isDir
        ? `${it.fileCount} files • ${it.humanSize}`
        : it.humanSize
      : it.error || "Không tồn tại";
    if (!it.exists) right.style.color = "#fca5a5";
    row.append(left, right);
    list.appendChild(row);
  }

  renderSavedPathChips("savedSendChips", state.config?.savedSendPaths || [], (entry) => {
    const cur = $("sendPathsInput").value.trim();
    const lines = cur ? cur.split("\n").map((s) => s.trim()) : [];
    if (!lines.includes(entry.path)) {
      lines.push(entry.path);
      $("sendPathsInput").value = lines.join("\n");
      inspectPaths(true);
    }
  }, async (idx) => {
    const next = [...(state.config.savedSendPaths || [])];
    next.splice(idx, 1);
    const res = await api("/api/config", "POST", { savedSendPaths: next });
    state.config = res.config;
    renderSendInspection();
  });
}

function renderReceiveInspection() {
  const info = state.receiveInspection || { partials: [], recentFiles: [] };
  const statusEl = $("receiveDirStatus");
  if (info.exists && info.isDir) {
    statusEl.textContent = `✅ Đang trỏ tới: ${info.absPath} (${info.writable ? "Có quyền ghi" : "Chỉ đọc"})`;
    statusEl.style.color = "#6ee7b7";
  } else {
    statusEl.textContent = `ℹ️ ${info.error || "Thư mục sẽ được tự động tạo khi nhận file"} (${info.absPath || ""})`;
    statusEl.style.color = "#fcd34d";
  }

  // Badge on tab if partial files exist
  $("partialTabBadge").classList.toggle("hidden", !(info.partials && info.partials.length > 0));

  // Render interrupted .partial + .crocmap files
  const partialWrap = $("partialFilesContainer");
  partialWrap.innerHTML = "";
  for (const pf of info.partials || []) {
    const box = document.createElement("div");
    box.className = "partial-alert";
    const pctText = pf.hasCrocmap
      ? `${pf.percent.toFixed(1)}% (${pf.doneChunks}/${pf.totalChunks} chunks từ .crocmap)`
      : `Chưa rõ % (${pf.humanSize})`;
    box.innerHTML = `
      <div style="font-weight:700; color:#fcd34d; margin-bottom:4px;">
        ⚠️ Phát hiện file nhận dở dang: <span class="mono">${escapeHTML(pf.targetName)}</span>
      </div>
      <div class="subtext" style="color:#fde68a; margin-bottom:6px;">
        Tiến độ đã lưu: <strong>${escapeHTML(pctText)}</strong> — Có thể Resume 1→1 để chỉ tải phần còn thiếu!
      </div>
    `;
    const btnAskResume = document.createElement("button");
    btnAskResume.className = "btn warning sm";
    btnAskResume.textContent = "🙋 Đăng Thẻ Yêu cầu Sender Gửi Bù 1 → 1 lên Nhóm";
    btnAskResume.onclick = async () => {
      const resumeCode = randomRoomCode("resume");
      await syncClient.sendMessage({
        kind: "resume_request",
        content: `Yêu cầu gửi bù 1-1 cho file ${pf.targetName}`,
        payload: {
          targetName: pf.targetName,
          percent: pf.percent || 0,
          resumeCode,
        },
      });
      toast("Đã đăng thẻ yêu cầu gửi bù 1→1 lên nhóm chat!", "success");
    };
    box.appendChild(btnAskResume);
    partialWrap.appendChild(box);
  }

  // Render recent received files
  const recentEl = $("recentReceivedList");
  recentEl.innerHTML = "";
  if (!info.recentFiles || info.recentFiles.length === 0) {
    recentEl.innerHTML = `<div class="subtext">Chưa có file hoàn chỉnh nào trong thư mục này.</div>`;
  } else {
    for (const f of info.recentFiles) {
      const row = document.createElement("div");
      row.className = "path-check-item";
      row.innerHTML = `
        <span class="mono" style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">✅ ${escapeHTML(f.name)}</span>
        <span class="subtext">${escapeHTML(f.humanSize)}</span>
      `;
      recentEl.appendChild(row);
    }
  }

  renderSavedPathChips("savedReceiveChips", state.config?.savedReceiveDirs || [], (entry) => {
    $("receiveDirInput").value = entry.path;
    inspectPaths(true);
  }, async (idx) => {
    const next = [...(state.config.savedReceiveDirs || [])];
    next.splice(idx, 1);
    const res = await api("/api/config", "POST", { savedReceiveDirs: next });
    state.config = res.config;
    renderReceiveInspection();
  });
}

function renderSavedPathChips(containerId, list, onSelect, onDelete) {
  const wrap = $(containerId);
  wrap.innerHTML = "";
  list.forEach((entry, idx) => {
    const chip = document.createElement("span");
    chip.className = "chip";
    chip.title = entry.path;
    const lbl = document.createElement("span");
    lbl.textContent = `📌 ${entry.label || entry.path}`;
    lbl.onclick = () => onSelect(entry);
    const del = document.createElement("span");
    del.className = "del";
    del.textContent = "×";
    del.onclick = (e) => {
      e.stopPropagation();
      onDelete(idx);
    };
    chip.append(lbl, del);
    wrap.appendChild(chip);
  });
}

async function inspectPaths(persist = false, createReceiveDir = false) {
  try {
    const res = await api("/api/paths/inspect", "POST", {
      sendPathsText: $("sendPathsInput").value,
      receiveDirText: $("receiveDirInput").value,
      createReceiveDir,
      persist,
    });
    state.config = res.config;
    state.sendInspection = res.sendInspection;
    state.receiveInspection = res.receiveInspection;
    renderSendInspection();
    renderReceiveInspection();
    schedulePreviewRefresh();
  } catch (err) {
    toast(err.message, "error");
  }
}

function collectCurrentSendRequest(overrideCode = "", overrideMode = "") {
  const slotA = normalizeSlot(state.roomState.relay_a);
  const slotB = normalizeSlot(state.roomState.relay_b);
  const relayA = slotA.url || slotA.directAddr || "";
  const relayB = slotB.url || slotB.directAddr || "";
  const mode = overrideMode || $("sendModeSelect").value;
  const isFanout = mode === "fanout";
  const dual = $("chkSendDualRelay").checked && Boolean(relayB);

  return {
    roomCode: (overrideCode || $("sendRoomCode").value || $("sharedRoomCode").value).trim(),
    relayA,
    relayB: dual ? relayB : "",
    relayPass: $("sharedRelayPass").value.trim() || state.config?.relayPass || "",
    dualRelay: dual,
    chunkPolicy: $("sendChunkPolicy").value,
    mode,
    receivers: isFanout ? Number($("sendReceiversCount").value || 2) : 1,
    minReceivers: isFanout ? Number($("sendMinReceivers").value || 1) : 1,
    waitTimeoutSec: Number($("sendWaitTimeout").value || 120),
    minRateBps: Number($("sendMinRateKiB").value || 0) * 1024,
    noLocal: $("chkSendNoLocal").checked,
    noCompress: $("chkSendNoCompress").checked,
    throttleUpload: $("sendThrottle").value.trim(),
    sendPathsText: $("sendPathsInput").value,
  };
}

function collectManualReceiveRequest() {
  const slotA = normalizeSlot(state.roomState.relay_a);
  const relayA = slotA.url || slotA.directAddr || "";
  return {
    roomCode: $("manualRecvCode").value.trim() || $("sharedRoomCode").value.trim(),
    relayA,
    relayPass: $("sharedRelayPass").value.trim() || state.config?.relayPass || "",
    fanout: $("chkManualRecvFanout").checked,
    noLocal: $("chkManualRecvNoLocal").checked,
    receiveDirText: $("receiveDirInput").value.trim(),
    simRecvRateBps: Number($("manualSimRecvKiB").value || 0) * 1024,
  };
}

let previewTimer = null;
function schedulePreviewRefresh() {
  clearTimeout(previewTimer);
  previewTimer = setTimeout(refreshCommandPreviews, 180);
}

async function refreshCommandPreviews() {
  if (!state.config) return;
  try {
    const res = await api("/api/transfer/preview", "POST", {
      send: collectCurrentSendRequest(),
      receive: collectManualReceiveRequest(),
    });
    $("sendCmdPreview").textContent = res.sendPreview || `(${res.sendError || "Chưa đủ thông tin"})`;
    $("recvCmdPreview").textContent = res.receivePreview || `(${res.receiveError || "Chưa đủ thông tin"})`;
  } catch (_) {}
}

async function launchGroupSend(isResume = false, customCode = "", targetPeerName = "") {
  const transferId = `tx-${Date.now()}-${Math.random().toString(16).slice(2, 6)}`;
  const req = collectCurrentSendRequest(customCode, isResume ? "1to1" : "");
  req.transferId = transferId;

  if (!req.relayA) {
    toast("Chưa có Relay A! Hãy bật Relay A hoặc nhập địa chỉ Relay A ở cột trái trước.", "error");
    return;
  }
  if (!req.roomCode || req.roomCode.length < 6) {
    req.roomCode = randomRoomCode(isResume ? "resume" : "nhom");
    $("sendRoomCode").value = req.roomCode;
  }

  try {
    const res = await api("/api/transfer/send", "POST", req);
    state.activeSendTransferId = transferId;
    selectProcessTab(res.process.id);
    expandConsole();

    const validFiles = (res.sendInspection?.items || [])
      .filter((i) => i.exists)
      .map((i) => i.name);

    await syncClient.updatePresence({
      statusText: req.mode === "fanout" ? `Đang gửi 1→${req.receivers}` : "Đang gửi 1→1",
    });

    await syncClient.sendMessage({
      kind: "transfer_offer",
      content: isResume
        ? `Phát bù 1→1 cho ${targetPeerName || "thành viên"} (mã: ${req.roomCode})`
        : `Phiên gửi file mới (${req.mode === "fanout" ? `1→${req.receivers}` : "1→1"})`,
      payload: {
        transferId,
        roomCode: req.roomCode,
        relayA: req.relayA,
        relayB: req.relayB,
        relayPass: req.relayPass,
        dualRelay: req.dualRelay,
        chunkPolicy: req.chunkPolicy,
        mode: req.mode,
        receivers: req.receivers,
        noLocal: req.noLocal,
        files: validFiles,
        totalBytes: res.sendInspection?.totalBytes || 0,
        totalHuman: res.sendInspection?.totalHuman || "",
        isResume,
      },
    });

    // Generate a fresh code for next session so subsequent sends never collide
    if (!isResume) {
      $("sendRoomCode").value = randomRoomCode("nhom");
      schedulePreviewRefresh();
    }
    toast("Đã chạy croc send & đăng Thẻ Phiên Truyền lên nhóm chat!", "success");
  } catch (err) {
    toast(err.message, "error");
  }
}

async function launchOneToOneResumeAsSender(resumeCode, receiverName) {
  await launchGroupSend(true, resumeCode, receiverName);
}

async function triggerOneClickReceiveFromCard(offerPayload, senderName, transferId) {
  const recvDir = $("receiveDirInput").value.trim() || state.config?.receiveDirText || "";
  const simRate = Number($("manualSimRecvKiB").value || 0) * 1024;
  try {
    state.activeReceiveContext = {
      transferId,
      roomCode: offerPayload.roomCode,
      senderName,
    };
    const res = await api("/api/transfer/receive", "POST", {
      transferId,
      roomCode: offerPayload.roomCode,
      relayA: offerPayload.relayA,
      relayPass: offerPayload.relayPass,
      fanout: offerPayload.mode === "fanout",
      noLocal: Boolean(offerPayload.noLocal),
      receiveDirText: recvDir,
      simRecvRateBps: simRate,
    });
    selectProcessTab(res.process.id);
    expandConsole();

    await syncClient.updatePresence({ statusText: "Đang nhận file..." });
    await syncClient.sendTransferParticipantStatus({
      transferId,
      status: "joining",
      detail: "Đang nhận...",
    });
    toast(`Đang nhận file từ ${senderName} về: ${recvDir}`, "success");
  } catch (err) {
    toast(err.message, "error");
  }
}

// ============================================================================
// LOCAL SSE STREAM (PROCESS LOGS, PROGRESS %, AUTO TUNNEL URL, KICK DETECTION)
// ============================================================================
function isLocalProcessRunning(id) {
  const p = state.processes.get(id);
  return Boolean(p && p.status === "running");
}

function connectLocalSSE() {
  const es = new EventSource("/api/events");
  es.onmessage = async (ev) => {
    try {
      const msg = JSON.parse(ev.data);
      if (msg.type === "snapshot" && Array.isArray(msg.data?.processes)) {
        for (const p of msg.data.processes) {
          state.processes.set(p.id, p);
        }
        if (!state.selectedProcId && msg.data.processes.length > 0) {
          state.selectedProcId = msg.data.processes[0].id;
        }
        renderConsole();
        renderRelaySlots();
      } else if (msg.type === "process_update" && msg.data) {
        const incoming = msg.data;
        const existing = state.processes.get(incoming.id);
        if (existing && (!incoming.logs || incoming.logs.length === 0)) {
          incoming.logs = existing.logs || [];
        }
        state.processes.set(incoming.id, incoming);
        if (!state.selectedProcId) state.selectedProcId = incoming.id;
        renderConsole();
        renderRelaySlots();
        await handleProcessLifecycleSideEffects(incoming);
      } else if (msg.type === "process_log" && msg.data) {
        const { processId, line } = msg.data;
        const proc = state.processes.get(processId);
        if (proc) {
          proc.logs = proc.logs || [];
          proc.logs.push(line);
          if (proc.logs.length > 300) proc.logs.shift();
          if (state.selectedProcId === processId) {
            appendSingleLogLine(line);
          }
        }
      } else if (msg.type === "tunnel_ready" && msg.data) {
        const { slot, wsUrl } = msg.data;
        const slotKey = slot === "b" ? "relay_b" : "relay_a";
        if (state.roomState[slotKey]?.active && state.roomState[slotKey]?.url === wsUrl) {
          return;
        }
        const pass = $("sharedRelayPass").value.trim() || state.config.relayPass;
        const lanIP = state.binaries?.lanIPs?.[0] || "";
        const port = (slot === "a" ? state.config.localRelayAPorts : state.config.localRelayBPorts)
          .split(",")[0]
          .trim();
        const directAddr = lanIP && port ? `${lanIP}:${port}` : "";
        await publishRelayToGroup(slot, wsUrl, directAddr, "cloudflare-ws", pass);
      } else if (msg.type === "fanout_kicked" && msg.data) {
        // Switch right pane to Receive tab to highlight the .partial resume alert!
        await inspectPaths(false);
        switchRightTab("receive");
        toast("⚠️ Bạn đã bị Relay ngắt khỏi phiên Fan-out do tốc độ chậm. File .partial đã lưu sẵn sàng để Resume 1→1!", "error");
      }
    } catch (_) {}
  };
}

async function handleProcessLifecycleSideEffects(proc) {
  if (proc.status === "running") return;

  if (proc.kind === "receive") {
    await inspectPaths(false);
    await syncClient.updatePresence({ statusText: "Sẵn sàng" });
    if (proc.transferId) {
      if (proc.status === "completed") {
        toast("🎉 Đã nhận file hoàn tất 100%!", "success");
        await syncClient.sendTransferParticipantStatus({
          transferId: proc.transferId,
          status: "completed",
          detail: "Hoàn tất 100%",
          pct: 100,
        });
      } else if (proc.status === "kicked") {
        await syncClient.sendTransferParticipantStatus({
          transferId: proc.transferId,
          status: "kicked",
          detail: "Bị kick (đã giữ .partial)",
        });
      } else if (proc.status === "failed") {
        await syncClient.sendTransferParticipantStatus({
          transferId: proc.transferId,
          status: "failed",
          detail: "Gián đoạn",
        });
      }
    }
  } else if (proc.kind === "send") {
    await syncClient.updatePresence({ statusText: "Sẵn sàng" });
    if (proc.status === "completed") {
      toast("✅ Phiên gửi file đã hoàn tất!", "success");
    }
  }
}

// ============================================================================
// CONSOLE RENDERING
// ============================================================================
function selectProcessTab(id) {
  state.selectedProcId = id;
  renderConsole();
}

function expandConsole() {
  $("consoleDrawer").classList.remove("collapsed");
  $("btnToggleConsole").textContent = "Thu gọn ▼";
}

function renderConsole() {
  const tabsWrap = $("procTabs");
  const procs = Array.from(state.processes.values());
  if (procs.length === 0) {
    tabsWrap.innerHTML = `<span class="subtext">Chưa có tiến trình CLI nào chạy</span>`;
    $("btnStopSelectedProc").classList.add("hidden");
    return;
  }

  tabsWrap.innerHTML = "";
  for (const p of procs) {
    const tab = document.createElement("button");
    tab.className = "proc-tab" + (p.id === state.selectedProcId ? " active" : "");
    let dotClass = "amber";
    if (p.status === "running") dotClass = "green";
    else if (p.status === "completed") dotClass = "green";
    else if (p.status === "failed" || p.status === "kicked") dotClass = "red";
    tab.innerHTML = `<span class="dot ${dotClass}"></span><span>${escapeHTML(p.kind)} (${escapeHTML(
      p.status
    )})</span>`;
    tab.onclick = () => selectProcessTab(p.id);
    tabsWrap.appendChild(tab);
  }

  const sel = state.processes.get(state.selectedProcId) || procs[0];
  if (!sel) return;
  state.selectedProcId = sel.id;

  $("procCmdLine").textContent = sel.commandPreview || sel.title;
  $("procCmdLine").title = sel.commandPreview || "";
  $("procSpeedBadge").textContent = sel.speedText || "";
  const pct = Math.max(0, Math.min(100, Number(sel.progressPct || 0)));
  $("procProgressFill").style.width = `${pct}%`;
  $("procPctLabel").textContent = `${pct.toFixed(0)}%`;

  const stopBtn = $("btnStopSelectedProc");
  stopBtn.classList.toggle("hidden", sel.status !== "running");
  stopBtn.onclick = async () => {
    try {
      await api("/api/processes/stop", "POST", { id: sel.id });
      toast(`Đã dừng ${sel.id}`);
    } catch (err) {
      toast(err.message, "error");
    }
  };

  const logEl = $("procLogOutput");
  logEl.textContent = (sel.logs && sel.logs.length > 0)
    ? sel.logs.join("\n")
    : `Đang chạy PID ${sel.pid}: ${sel.title}...`;
  logEl.scrollTop = logEl.scrollHeight;
}

function appendSingleLogLine(line) {
  const logEl = $("procLogOutput");
  logEl.textContent += (logEl.textContent ? "\n" : "") + line;
  logEl.scrollTop = logEl.scrollHeight;
}

// ============================================================================
// SETTINGS MODAL (SUPABASE URL/KEY + INVITE TOKEN + BINARY PATHS)
// ============================================================================
function openSettingsModal() {
  const c = state.config;
  $("cfgDisplayName").value = c.displayName || "";
  $("cfgGroupRoom").value = c.groupRoom || "";
  $("cfgSupabaseUrl").value = c.supabaseUrl || "";
  $("cfgSupabaseKey").value = c.supabaseAnonKey || "";
  $("cfgCrocPath").value = c.crocPath || "";
  $("cfgCloudflaredPath").value = c.cloudflaredPath || "";
  $("cfgRelayAPorts").value = c.localRelayAPorts || "";
  $("cfgRelayAWSPort").value = c.localRelayAWSPort || 8080;
  $("cfgRelayBPorts").value = c.localRelayBPorts || "";
  $("cfgRelayBWSPort").value = c.localRelayBWSPort || 8081;
  $("inviteTokenCurrent").value = state.inviteToken || "";
  $("schemaSqlViewer").value = state.schemaSQL || "";
  updateBinaryBadges();
  $("settingsModal").classList.remove("hidden");
}

function updateBinaryBadges() {
  const b = state.binaries;
  if (!b) return;
  $("crocBinBadge").textContent = b.crocAvailable
    ? `✅ ${b.crocVersion}`
    : "❌ Chưa tìm thấy croc";
  $("crocBinBadge").style.color = b.crocAvailable ? "#6ee7b7" : "#fca5a5";

  $("cfBinBadge").textContent = b.cloudflaredAvailable
    ? `✅ ${b.cloudflaredVersion}`
    : "⚠️ Chưa cài cloudflared";
  $("cfBinBadge").style.color = b.cloudflaredAvailable ? "#6ee7b7" : "#fcd34d";

  if (b.lanIPs && b.lanIPs.length > 0) {
    $("hostIpHint").textContent = `LAN IP máy bạn: ${b.lanIPs.join(", ")}`;
  }
}

function switchRightTab(which) {
  const isSend = which === "send";
  $("tabBtnSend").classList.toggle("active", isSend);
  $("tabBtnReceive").classList.toggle("active", !isSend);
  $("paneSend").classList.toggle("hidden", !isSend);
  $("paneReceive").classList.toggle("hidden", isSend);
}

// ============================================================================
// BOOTSTRAP & EVENT LISTENERS
// ============================================================================
async function initApp() {
  try {
    const boot = await api("/api/bootstrap");
    state.config = boot.config;
    state.inviteToken = boot.inviteToken;
    state.binaries = boot.binaries;
    state.sendInspection = boot.sendInspection;
    state.receiveInspection = boot.receiveInspection;
    state.schemaSQL = boot.schemaSQL;

    if (Array.isArray(boot.processes)) {
      for (const p of boot.processes) state.processes.set(p.id, p);
    }

    hydrateHeaderAndInputs();
    renderSendInspection();
    renderReceiveInspection();
    renderRelaySlots();
    renderConsole();
    updateBinaryBadges();
    connectLocalSSE();

    await reconnectGroupSync();
    schedulePreviewRefresh();

    // Auto-open Supabase config modal on very first launch if Supabase URL is empty
    if (!state.config.supabaseUrl && !localStorage.getItem("crochub_seen_welcome")) {
      localStorage.setItem("crochub_seen_welcome", "1");
      openSettingsModal();
    }
  } catch (err) {
    toast(`Lỗi khởi động: ${err.message}`, "error");
  }
}

function hydrateHeaderAndInputs() {
  const c = state.config;
  $("roomBadge").textContent = `#${c.groupRoom}`;
  $("userBadge").textContent = `👤 ${c.displayName}`;
  $("sharedRelayPass").value = c.relayPass || "";
  if (!$("sharedRoomCode").value) {
    $("sharedRoomCode").value = `${c.groupRoom}-phong`;
  }
  if (!$("sendRoomCode").value) {
    $("sendRoomCode").value = randomRoomCode("nhom");
  }
  $("sendPathsInput").value = c.sendPathsText || "";
  $("receiveDirInput").value = c.receiveDirText || "";
  $("chkSendNoLocal").checked = Boolean(c.noLocal);
  $("chkManualRecvNoLocal").checked = Boolean(c.noLocal);
  $("sendChunkPolicy").value = c.chunkPolicy || "dynamic";
}

async function reconnectGroupSync() {
  const c = state.config;
  await syncClient.connect({
    supabaseUrl: c.supabaseUrl,
    supabaseAnonKey: c.supabaseAnonKey,
    roomId: c.groupRoom,
    clientId: c.clientId,
    defaultPass: c.relayPass,
    presenceMeta: {
      displayName: c.displayName,
      os: state.binaries?.os || "",
      arch: state.binaries?.arch || "",
      statusText: "Sẵn sàng",
    },
  });
}

// Wire DOM Events
$("tabBtnSend").onclick = () => switchRightTab("send");
$("tabBtnReceive").onclick = () => {
  switchRightTab("receive");
  inspectPaths(false);
};

$("sendModeSelect").onchange = () => {
  const isFanout = $("sendModeSelect").value === "fanout";
  $("fanoutSettingsBox").classList.toggle("hidden", !isFanout);
  schedulePreviewRefresh();
};

$("btnMatchOnlineCount").onclick = () => {
  const others = Math.max(2, Number($("otherOnlineCount").textContent || 2));
  $("sendReceiversCount").value = String(others);
  $("sendMinReceivers").value = String(Math.max(1, others - 1));
  schedulePreviewRefresh();
};

$("btnNewSendCode").onclick = () => {
  $("sendRoomCode").value = randomRoomCode("nhom");
  schedulePreviewRefresh();
};

$("btnGenSharedCode").onclick = () => {
  const code = randomRoomCode("phong");
  $("sharedRoomCode").value = code;
  $("manualRecvCode").value = code;
  schedulePreviewRefresh();
};

$("btnCopyPass").onclick = () => copyText($("sharedRelayPass").value.trim(), "Relay Pass");
$("btnCopyCode").onclick = () => copyText($("sharedRoomCode").value.trim(), "Mã phòng");
$("btnCopySendCmd").onclick = () => copyText($("sendCmdPreview").textContent, "CLI Gửi");
$("btnCopyRecvCmd").onclick = () => copyText($("recvCmdPreview").textContent, "CLI Nhận");

$("btnSyncCredentials").onclick = async () => {
  const relayPass = $("sharedRelayPass").value.trim();
  const sharedCode = $("sharedRoomCode").value.trim();
  await api("/api/config", "POST", { relayPass });
  await syncClient.updateSharedCredentials({ relayPass, sharedCode });
  await syncClient.sendMessage({
    kind: "relay_share",
    content: "Cập nhật thông tin Key & Mã phòng chung",
    payload: {
      url: state.roomState.relay_a?.url || state.roomState.relay_a?.directAddr || "",
      relayPass,
      sharedCode,
    },
  });
  toast("Đã đồng bộ Key & Mã phòng lên nhóm!", "success");
};

$("btnShareQuickCard").onclick = async () => {
  const slotA = normalizeSlot(state.roomState.relay_a);
  const slotB = normalizeSlot(state.roomState.relay_b);
  await syncClient.sendMessage({
    kind: "relay_share",
    content: "Chia sẻ tổng hợp Kết nối, Key & Mã phòng hiện tại",
    payload: {
      slot: slotB.active ? "A + B" : slotA.active ? "A" : "",
      url: [slotA.url || slotA.directAddr, slotB.url].filter(Boolean).join(" | "),
      directAddr: slotA.directAddr || "",
      relayPass: $("sharedRelayPass").value.trim(),
      sharedCode: $("sharedRoomCode").value.trim(),
    },
  });
  toast("Đã gửi thẻ kết nối vào nhóm chat!", "success");
};

$("btnProbeAll").onclick = async () => {
  toast("Đang kiểm tra kết nối tới Relay A & B...");
  await runProbeSilent();
  toast("Đã cập nhật trạng thái kết nối & RTT!", "success");
};

// Manual Relay Slot A / B Save
$("btnCancelManualA").onclick = () => $("slotEditorA").classList.add("hidden");
$("btnCancelManualB").onclick = () => $("slotEditorB").classList.add("hidden");

$("btnSaveManualA").onclick = async () => {
  const url = $("editUrlA").value.trim();
  const directAddr = $("editDirectA").value.trim();
  if (!url && !directAddr) {
    toast("Vui lòng nhập URL hoặc IP:Port cho Relay A", "error");
    return;
  }
  $("slotEditorA").classList.add("hidden");
  await publishRelayToGroup("a", url || directAddr, directAddr, "manual", $("sharedRelayPass").value.trim());
};

$("btnSaveManualB").onclick = async () => {
  const url = $("editUrlB").value.trim();
  if (!url) {
    toast("Vui lòng nhập URL hoặc IP:Port cho Relay B", "error");
    return;
  }
  $("slotEditorB").classList.add("hidden");
  await publishRelayToGroup("b", url, "", "manual", $("sharedRelayPass").value.trim());
};

// Chat form
$("chatForm").onsubmit = async (e) => {
  e.preventDefault();
  const txt = $("chatInput").value.trim();
  if (!txt) return;
  $("chatInput").value = "";
  await syncClient.sendMessage({ kind: "chat", content: txt });
};

// Text Path Manager Buttons
$("btnCheckSendPaths").onclick = () => inspectPaths(true, false);
$("sendPathsInput").onchange = () => inspectPaths(true, false);

$("btnBookmarkSendPath").onclick = async () => {
  const firstLine = $("sendPathsInput")
    .value.split("\n")
    .map((s) => s.trim())
    .find(Boolean);
  if (!firstLine) {
    toast("Hãy nhập ít nhất 1 đường dẫn file gửi trước khi lưu mẫu", "error");
    return;
  }
  const label = firstLine.split(/[\\/]/).pop() || firstLine;
  const next = [...(state.config.savedSendPaths || [])];
  if (!next.some((x) => x.path === firstLine)) {
    next.push({ label, path: firstLine });
    const res = await api("/api/config", "POST", { savedSendPaths: next });
    state.config = res.config;
    renderSendInspection();
    toast("Đã lưu địa chỉ gửi mẫu!", "success");
  }
};

$("btnCheckRecvDir").onclick = () => inspectPaths(true, false);
$("btnCreateRecvDir").onclick = () => inspectPaths(true, true).then(() => toast("Đã kiểm tra / tạo thư mục nhận!", "success"));
$("btnRefreshRecvFiles").onclick = () => inspectPaths(false, false);
$("receiveDirInput").onchange = () => inspectPaths(true, false);

$("btnBookmarkRecvDir").onclick = async () => {
  const dir = $("receiveDirInput").value.trim();
  if (!dir) return;
  const label = dir.split(/[\\/]/).pop() || dir;
  const next = [...(state.config.savedReceiveDirs || [])];
  if (!next.some((x) => x.path === dir)) {
    next.push({ label, path: dir });
    const res = await api("/api/config", "POST", { savedReceiveDirs: next });
    state.config = res.config;
    renderReceiveInspection();
    toast("Đã lưu thư mục nhận mẫu!", "success");
  }
};

// Live preview triggers
for (const id of [
  "sendRoomCode",
  "sendReceiversCount",
  "sendMinReceivers",
  "sendWaitTimeout",
  "sendMinRateKiB",
  "chkSendDualRelay",
  "sendChunkPolicy",
  "sendThrottle",
  "chkSendNoLocal",
  "chkSendNoCompress",
  "manualRecvCode",
  "chkManualRecvFanout",
  "chkManualRecvNoLocal",
  "manualSimRecvKiB",
]) {
  $(id).addEventListener("input", schedulePreviewRefresh);
  $(id).addEventListener("change", schedulePreviewRefresh);
}

$("btnLaunchSend").onclick = () => launchGroupSend(false);
$("btnLaunchManualRecv").onclick = async () => {
  const req = collectManualReceiveRequest();
  try {
    const res = await api("/api/transfer/receive", "POST", req);
    selectProcessTab(res.process.id);
    expandConsole();
    toast("Đã khởi chạy tiến trình nhận file!", "success");
  } catch (err) {
    toast(err.message, "error");
  }
};

// Console toggle
$("btnToggleConsole").onclick = () => {
  const dr = $("consoleDrawer");
  const collapsed = dr.classList.toggle("collapsed");
  $("btnToggleConsole").textContent = collapsed ? "Mở rộng ▲" : "Thu gọn ▼";
};

// Settings Modal Events
$("btnOpenSettings").onclick = openSettingsModal;
$("btnCloseSettings").onclick = () => $("settingsModal").classList.add("hidden");
$("btnCancelSettings").onclick = () => $("settingsModal").classList.add("hidden");

$("btnToggleKeyMask").onclick = () => {
  const inp = $("cfgSupabaseKey");
  inp.type = inp.type === "password" ? "text" : "password";
};

$("btnCopySchemaSQL").onclick = () => copyText(state.schemaSQL, "SQL Schema");
$("btnCopyInvite").onclick = () => copyText($("inviteTokenCurrent").value, "Mã mời nhóm");

$("btnApplyInvite").onclick = async () => {
  const token = $("inviteTokenInput").value.trim();
  if (!token) {
    toast("Hãy dán mã crochub://v1/... trước", "error");
    return;
  }
  try {
    const res = await api("/api/invite/decode", "POST", { token, apply: true });
    state.config = res.config;
    state.inviteToken = res.inviteToken;
    openSettingsModal();
    hydrateHeaderAndInputs();
    await reconnectGroupSync();
    toast("Đã áp dụng Mã Mời & kết nối vào nhóm!", "success");
  } catch (err) {
    toast(err.message, "error");
  }
};

$("btnTestSupabase").onclick = async () => {
  const out = $("supabaseTestResult");
  out.textContent = "Đang kiểm tra...";
  out.style.color = "var(--text-muted)";
  try {
    const res = await api("/api/supabase/test", "POST", {
      supabaseUrl: $("cfgSupabaseUrl").value.trim(),
      supabaseAnonKey: $("cfgSupabaseKey").value.trim(),
    });
    out.textContent = res.message;
    out.style.color = res.keyValid ? (res.tablesReady ? "#6ee7b7" : "#fcd34d") : "#fca5a5";
  } catch (err) {
    out.textContent = err.message;
    out.style.color = "#fca5a5";
  }
};

$("btnSaveSettings").onclick = async () => {
  try {
    const res = await api("/api/config", "POST", {
      displayName: $("cfgDisplayName").value.trim(),
      groupRoom: $("cfgGroupRoom").value.trim(),
      supabaseUrl: $("cfgSupabaseUrl").value.trim(),
      supabaseAnonKey: $("cfgSupabaseKey").value.trim(),
      crocPath: $("cfgCrocPath").value.trim(),
      cloudflaredPath: $("cfgCloudflaredPath").value.trim(),
      localRelayAPorts: $("cfgRelayAPorts").value.trim(),
      localRelayAWSPort: Number($("cfgRelayAWSPort").value || 8080),
      localRelayBPorts: $("cfgRelayBPorts").value.trim(),
      localRelayBWSPort: Number($("cfgRelayBWSPort").value || 8081),
    });
    state.config = res.config;
    state.inviteToken = res.inviteToken;
    state.binaries = res.binaries;
    $("inviteTokenCurrent").value = res.inviteToken;
    $("settingsModal").classList.add("hidden");
    hydrateHeaderAndInputs();
    updateBinaryBadges();
    await reconnectGroupSync();
    toast("Đã lưu cấu hình & kết nối lại!", "success");
  } catch (err) {
    toast(err.message, "error");
  }
};

initApp();
