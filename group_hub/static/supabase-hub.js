// ============================================================================
// CROC GROUP HUB - SUPABASE SYNC ENGINE (Realtime Presence + Broadcast + SQL)
// Supports:
//   1. Official @supabase/supabase-js v2 (ESM CDN with automatic mirror)
//   2. Native Phoenix WebSocket + PostgREST fallback (if JS CDNs are blocked)
//   3. Local BroadcastChannel preview mode (when Supabase URL/Key not set yet)
// Enforces unlimited chat members + strict maximum of 2 Relay Slots (A & B).
// ============================================================================

const CDN_CANDIDATES = [
  "https://cdn.jsdelivr.net/npm/@supabase/supabase-js@2/+esm",
  "https://esm.sh/@supabase/supabase-js@2",
];

let cachedCreateClient = null;

async function loadSupabaseSDK() {
  if (cachedCreateClient) return cachedCreateClient;
  for (const url of CDN_CANDIDATES) {
    try {
      const mod = await import(url);
      if (mod && typeof mod.createClient === "function") {
        cachedCreateClient = mod.createClient;
        return cachedCreateClient;
      }
    } catch (_err) {
      // Try next CDN mirror or fall back to built-in native WebSocket client.
    }
  }
  return null;
}

export function createEmptyRoomState(defaultPass = "croc-nhom-secret") {
  return {
    relay_pass: defaultPass,
    shared_code: "",
    relay_a: { active: false, url: "", directAddr: "", ownerId: "", ownerName: "", mode: "", updatedAt: 0 },
    relay_b: { active: false, url: "", directAddr: "", ownerId: "", ownerName: "", mode: "", updatedAt: 0 },
    updated_by: "",
    updated_at: null,
  };
}

export function normalizeSlot(raw) {
  if (!raw || typeof raw !== "object") {
    return { active: false, url: "", directAddr: "", ownerId: "", ownerName: "", mode: "", updatedAt: 0 };
  }
  const url = String(raw.url || "").trim();
  const directAddr = String(raw.directAddr || "").trim();
  const active = Boolean(raw.active) && (url !== "" || directAddr !== "");
  return {
    active,
    url,
    directAddr,
    ownerId: String(raw.ownerId || ""),
    ownerName: String(raw.ownerName || ""),
    mode: String(raw.mode || ""),
    updatedAt: Number(raw.updatedAt || 0),
  };
}

export function countActiveRelays(roomState) {
  if (!roomState) return 0;
  return (normalizeSlot(roomState.relay_a).active ? 1 : 0) + (normalizeSlot(roomState.relay_b).active ? 1 : 0);
}

export class GroupSyncClient {
  constructor(callbacks) {
    this.cb = callbacks || {};
    this.mode = "disconnected"; // "supabase-db" | "supabase-realtime" | "supabase-native" | "local-preview" | "disconnected"
    this.supabase = null;
    this.channel = null;
    this.localBC = null;
    this.nativeWS = null;
    this.nativeHeartbeat = null;
    this.roomId = "";
    this.clientId = "";
    this.presenceMeta = {};
    this.dbEnabled = false;
    this.seenMessageIds = new Set();
    this.roomState = createEmptyRoomState();
    this.messages = [];
    this.peers = new Map();
  }

  async connect({ supabaseUrl, supabaseAnonKey, roomId, clientId, presenceMeta, defaultPass }) {
    await this.disconnect();

    this.roomId = String(roomId || "nhom-croc-01").trim();
    this.clientId = String(clientId || "node-local").trim();
    this.presenceMeta = { ...presenceMeta, clientId: this.clientId };
    this.roomState = createEmptyRoomState(defaultPass);
    this.seenMessageIds.clear();
    this.messages = [];
    this.peers.clear();

    const cleanUrl = String(supabaseUrl || "").trim().replace(/\/+$/, "");
    const cleanKey = String(supabaseAnonKey || "").trim();

    if (!cleanUrl || !cleanKey) {
      this._connectLocalPreview();
      return;
    }

    this._setStatus("connecting", "Đang kết nối Supabase...");
    const createClient = await loadSupabaseSDK();
    if (createClient) {
      await this._connectOfficialSDK(createClient, cleanUrl, cleanKey);
    } else {
      await this._connectNativeFallback(cleanUrl, cleanKey);
    }
  }

  async disconnect() {
    if (this.channel && this.supabase) {
      try {
        await this.supabase.removeChannel(this.channel);
      } catch (_) {}
    }
    this.channel = null;
    this.supabase = null;

    if (this.localBC) {
      try {
        this.localBC.postMessage({
          type: "peer_leave",
          clientId: this.clientId,
        });
        this.localBC.close();
      } catch (_) {}
      this.localBC = null;
    }

    if (this.nativeHeartbeat) {
      clearInterval(this.nativeHeartbeat);
      this.nativeHeartbeat = null;
    }
    if (this.nativeWS) {
      try {
        this.nativeWS.close();
      } catch (_) {}
      this.nativeWS = null;
    }
  }

  // ---------------------------------------------------------------------------
  // 1. Official @supabase/supabase-js Mode (Realtime + Auto-detected SQL DB)
  // ---------------------------------------------------------------------------
  async _connectOfficialSDK(createClient, supabaseUrl, supabaseAnonKey) {
    try {
      this.supabase = createClient(supabaseUrl, supabaseAnonKey, {
        auth: { persistSession: false, autoRefreshToken: false },
        realtime: { params: { eventsPerSecond: 20 } },
      });

      // Check if optional SQL tables exist; gracefully fall back if not created yet.
      this.dbEnabled = await this._loadInitialFromPostgres();

      const topic = `croc-hub:${this.roomId}`;
      const ch = this.supabase.channel(topic, {
        config: {
          broadcast: { self: true },
          presence: { key: this.clientId },
        },
      });

      ch.on("presence", { event: "sync" }, () => {
        const state = ch.presenceState();
        this.peers.clear();
        for (const [key, list] of Object.entries(state)) {
          if (Array.isArray(list) && list.length > 0) {
            const latest = list[list.length - 1];
            this.peers.set(key, latest);
          }
        }
        this._emitPeers();
      });

      ch.on("broadcast", { event: "room_state" }, ({ payload }) => {
        if (payload && payload.state) {
          this._applyRoomState(payload.state);
        }
      });

      ch.on("broadcast", { event: "chat_item" }, ({ payload }) => {
        if (payload && payload.item) {
          this._ingestMessage(payload.item);
        }
      });

      ch.on("broadcast", { event: "transfer_participant" }, ({ payload }) => {
        if (payload && this.cb.onTransferParticipant) {
          this.cb.onTransferParticipant(payload);
        }
      });

      ch.on("broadcast", { event: "sync_request" }, ({ payload }) => {
        if (!payload || payload.requesterId === this.clientId) return;
        // Help newly joined peers hydrate state even in zero-SQL mode!
        if (countActiveRelays(this.roomState) > 0 || this.messages.length > 0) {
          ch.send({
            type: "broadcast",
            event: "sync_snapshot",
            payload: {
              targetId: payload.requesterId,
              roomState: this.roomState,
              recentMessages: this.messages.slice(-40),
            },
          });
        }
      });

      ch.on("broadcast", { event: "sync_snapshot" }, ({ payload }) => {
        if (!payload || (payload.targetId && payload.targetId !== this.clientId)) return;
        if (payload.roomState && !this.dbEnabled) {
          this._applyRoomState(payload.roomState);
        }
        if (Array.isArray(payload.recentMessages)) {
          for (const msg of payload.recentMessages) {
            this._ingestMessage(msg);
          }
        }
      });

      if (this.dbEnabled) {
        ch.on(
          "postgres_changes",
          {
            event: "*",
            schema: "public",
            table: "croc_hub_rooms",
            filter: `room_id=eq.${this.roomId}`,
          },
          (change) => {
            if (change.new) {
              this._applyRoomState(change.new);
            }
          }
        );
        ch.on(
          "postgres_changes",
          {
            event: "INSERT",
            schema: "public",
            table: "croc_hub_messages",
            filter: `room_id=eq.${this.roomId}`,
          },
          (change) => {
            if (change.new) {
              this._ingestMessage(change.new);
            }
          }
        );
      }

      this.channel = ch;
      ch.subscribe(async (status, err) => {
        if (status === "SUBSCRIBED") {
          this.mode = this.dbEnabled ? "supabase-db" : "supabase-realtime";
          this._setStatus(
            this.mode,
            this.dbEnabled
              ? "Supabase: Realtime + Lưu trữ SQL"
              : "Supabase: Realtime Live (Không cần SQL)"
          );
          await ch.track({
            ...this.presenceMeta,
            onlineAt: Date.now(),
          });
          await ch.send({
            type: "broadcast",
            event: "sync_request",
            payload: { requesterId: this.clientId },
          });
        } else if (status === "CHANNEL_ERROR" || status === "TIMED_OUT") {
          this._setStatus(
            "error",
            `Lỗi kênh Supabase (${status})${err ? ": " + err.message : ""}`
          );
        }
      });
    } catch (err) {
      this._setStatus("error", `Không thể khởi tạo Supabase: ${err.message || err}`);
    }
  }

  async _loadInitialFromPostgres() {
    if (!this.supabase) return false;
    try {
      const { data: roomRow, error: roomErr } = await this.supabase
        .from("croc_hub_rooms")
        .select("*")
        .eq("room_id", this.roomId)
        .maybeSingle();

      if (roomErr) {
        // Table not created yet -> gracefully run in Realtime-only mode.
        return false;
      }

      if (roomRow) {
        this._applyRoomState(roomRow);
      } else {
        await this.supabase.from("croc_hub_rooms").upsert(
          {
            room_id: this.roomId,
            relay_pass: this.roomState.relay_pass,
            shared_code: this.roomState.shared_code,
            relay_a: this.roomState.relay_a,
            relay_b: this.roomState.relay_b,
            updated_by: this.presenceMeta.displayName || this.clientId,
          },
          { onConflict: "room_id" }
        );
      }

      const { data: msgRows, error: msgErr } = await this.supabase
        .from("croc_hub_messages")
        .select("*")
        .eq("room_id", this.roomId)
        .order("created_at", { ascending: false })
        .limit(80);

      if (!msgErr && Array.isArray(msgRows)) {
        const chronological = msgRows.reverse();
        for (const row of chronological) {
          this._ingestMessage(row, true);
        }
        if (this.cb.onMessagesBatch) {
          this.cb.onMessagesBatch(this.messages);
        }
      }
      return true;
    } catch (_) {
      return false;
    }
  }

  // ---------------------------------------------------------------------------
  // 2. Native Phoenix WebSocket Fallback (if external JS CDNs are unreachable)
  // ---------------------------------------------------------------------------
  async _connectNativeFallback(supabaseUrl, supabaseAnonKey) {
    try {
      const wsBase = supabaseUrl.replace(/^http/i, "ws");
      const wsUrl = `${wsBase}/realtime/v1/websocket?apikey=${encodeURIComponent(
        supabaseAnonKey
      )}&vsn=1.0.0`;
      const topic = `realtime:croc-hub:${this.roomId}`;
      const ws = new WebSocket(wsUrl);
      this.nativeWS = ws;
      this.supabaseRestBase = supabaseUrl;
      this.supabaseRestKey = supabaseAnonKey;

      ws.onopen = () => {
        this.mode = "supabase-native";
        this._setStatus("supabase-native", "Supabase: Kết nối WebSocket Trực tiếp");
        ws.send(
          JSON.stringify({
            topic,
            event: "phx_join",
            payload: {
              config: {
                broadcast: { self: true },
                presence: { key: this.clientId },
              },
            },
            ref: "1",
          })
        );
        this.peers.set(this.clientId, { ...this.presenceMeta, onlineAt: Date.now() });
        this._emitPeers();
        this._sendNativeBroadcast("peer_announce", { peer: this.peers.get(this.clientId) });
        this.nativeHeartbeat = setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(
              JSON.stringify({
                topic: "phoenix",
                event: "heartbeat",
                payload: {},
                ref: String(Date.now()),
              })
            );
            this._sendNativeBroadcast("peer_announce", { peer: this.peers.get(this.clientId) });
          }
        }, 20000);
      };

      ws.onmessage = (ev) => {
        try {
          const pkt = JSON.parse(ev.data);
          if (pkt.event === "broadcast" && pkt.payload) {
            const inner = pkt.payload;
            if (inner.event === "room_state" && inner.payload?.state) {
              this._applyRoomState(inner.payload.state);
            } else if (inner.event === "chat_item" && inner.payload?.item) {
              this._ingestMessage(inner.payload.item);
            } else if (inner.event === "transfer_participant" && inner.payload) {
              if (this.cb.onTransferParticipant) this.cb.onTransferParticipant(inner.payload);
            } else if (inner.event === "peer_announce" && inner.payload?.peer) {
              this.peers.set(inner.payload.peer.clientId, inner.payload.peer);
              this._emitPeers();
            }
          }
        } catch (_) {}
      };

      ws.onerror = () => {
        this._setStatus("error", "Không thể kết nối WebSocket tới Supabase");
      };
    } catch (err) {
      this._setStatus("error", `Lỗi kết nối Supabase: ${err.message || err}`);
    }
  }

  _sendNativeBroadcast(eventName, payload) {
    if (!this.nativeWS || this.nativeWS.readyState !== WebSocket.OPEN) return;
    this.nativeWS.send(
      JSON.stringify({
        topic: `realtime:croc-hub:${this.roomId}`,
        event: "broadcast",
        payload: { type: "broadcast", event: eventName, payload },
        ref: String(Date.now()),
      })
    );
  }

  // ---------------------------------------------------------------------------
  // 3. Local Multi-Tab Preview Mode (when Supabase URL/Key is blank)
  // ---------------------------------------------------------------------------
  _connectLocalPreview() {
    this.mode = "local-preview";
    this._setStatus(
      "local-preview",
      "Chế độ Local Tab (Chưa điền Supabase — bấm Cấu hình Supabase để đồng bộ Internet)"
    );

    const storageRoomKey = `crochub_room_${this.roomId}`;
    const storageMsgKey = `crochub_msgs_${this.roomId}`;
    try {
      const savedRoom = JSON.parse(localStorage.getItem(storageRoomKey) || "null");
      if (savedRoom) this._applyRoomState(savedRoom);
      const savedMsgs = JSON.parse(localStorage.getItem(storageMsgKey) || "[]");
      if (Array.isArray(savedMsgs)) {
        for (const m of savedMsgs) this._ingestMessage(m, true);
        if (this.cb.onMessagesBatch) this.cb.onMessagesBatch(this.messages);
      }
    } catch (_) {}

    this.peers.set(this.clientId, { ...this.presenceMeta, onlineAt: Date.now() });
    this._emitPeers();

    if (typeof BroadcastChannel !== "undefined") {
      const bc = new BroadcastChannel(`croc-hub-local:${this.roomId}`);
      this.localBC = bc;
      bc.onmessage = (ev) => {
        const msg = ev.data || {};
        if (msg.type === "peer_hello" || msg.type === "peer_reply") {
          if (msg.peer && msg.peer.clientId) {
            this.peers.set(msg.peer.clientId, msg.peer);
            this._emitPeers();
          }
          if (msg.type === "peer_hello" && msg.peer?.clientId !== this.clientId) {
            bc.postMessage({
              type: "peer_reply",
              peer: this.peers.get(this.clientId),
            });
          }
        } else if (msg.type === "peer_leave" && msg.clientId) {
          this.peers.delete(msg.clientId);
          this._emitPeers();
        } else if (msg.type === "room_state" && msg.state) {
          this._applyRoomState(msg.state);
        } else if (msg.type === "chat_item" && msg.item) {
          this._ingestMessage(msg.item);
        } else if (msg.type === "transfer_participant" && msg.payload) {
          if (this.cb.onTransferParticipant) this.cb.onTransferParticipant(msg.payload);
        }
      };
      bc.postMessage({
        type: "peer_hello",
        peer: this.peers.get(this.clientId),
      });
    }
  }

  // ---------------------------------------------------------------------------
  // Actions: Presence, 2-Relay Cap Management, Chat & Transfer Cards
  // ---------------------------------------------------------------------------
  async updatePresence(patch) {
    this.presenceMeta = {
      ...this.presenceMeta,
      ...patch,
      clientId: this.clientId,
    };
    this.peers.set(this.clientId, { ...this.presenceMeta, onlineAt: Date.now() });
    this._emitPeers();

    if (this.channel && (this.mode === "supabase-db" || this.mode === "supabase-realtime")) {
      try {
        await this.channel.track({ ...this.presenceMeta, onlineAt: Date.now() });
      } catch (_) {}
    } else if (this.mode === "supabase-native") {
      this._sendNativeBroadcast("peer_announce", { peer: this.peers.get(this.clientId) });
    } else if (this.localBC) {
      this.localBC.postMessage({
        type: "peer_reply",
        peer: this.peers.get(this.clientId),
      });
    }
  }

  /**
   * Updates Relay Slot "a" or "b" while strictly enforcing the 2-Relay maximum.
   */
  async updateRelaySlot(slotKey, slotPatch, extraCredentials = {}) {
    const normKey = String(slotKey).toLowerCase() === "b" ? "relay_b" : "relay_a";
    const currentSlot = normalizeSlot(this.roomState[normKey]);
    const otherKey = normKey === "relay_a" ? "relay_b" : "relay_a";
    const otherSlot = normalizeSlot(this.roomState[otherKey]);

    // Enforce ownership if slot is already active and owned by another online peer unless forceRelease is true.
    if (
      slotPatch.active &&
      currentSlot.active &&
      currentSlot.ownerId &&
      currentSlot.ownerId !== this.clientId &&
      !slotPatch.forceOverride
    ) {
      throw new Error(
        `Slot ${normKey === "relay_a" ? "Relay A" : "Relay B"} đang được giữ bởi "${currentSlot.ownerName}". Tối đa chỉ cho phép 2 Relay (A & B).`
      );
    }

    const updatedSlot = normalizeSlot({
      ...currentSlot,
      ...slotPatch,
      updatedAt: Date.now(),
    });

    const nextState = {
      ...this.roomState,
      [normKey]: updatedSlot,
      [otherKey]: otherSlot,
      relay_pass:
        extraCredentials.relayPass !== undefined
          ? String(extraCredentials.relayPass)
          : this.roomState.relay_pass,
      shared_code:
        extraCredentials.sharedCode !== undefined
          ? String(extraCredentials.sharedCode)
          : this.roomState.shared_code,
      updated_by: this.presenceMeta.displayName || this.clientId,
      updated_at: new Date().toISOString(),
    };

    await this._publishRoomState(nextState);
    return nextState;
  }

  async updateSharedCredentials({ relayPass, sharedCode }) {
    const nextState = {
      ...this.roomState,
      relay_pass: relayPass !== undefined ? String(relayPass) : this.roomState.relay_pass,
      shared_code: sharedCode !== undefined ? String(sharedCode) : this.roomState.shared_code,
      updated_by: this.presenceMeta.displayName || this.clientId,
      updated_at: new Date().toISOString(),
    };
    await this._publishRoomState(nextState);
    return nextState;
  }

  async _publishRoomState(nextState) {
    this._applyRoomState(nextState);

    if (this.channel) {
      await this.channel.send({
        type: "broadcast",
        event: "room_state",
        payload: { state: nextState },
      });
    }
    if (this.dbEnabled && this.supabase) {
      await this.supabase.from("croc_hub_rooms").upsert(
        {
          room_id: this.roomId,
          relay_pass: nextState.relay_pass,
          shared_code: nextState.shared_code,
          relay_a: nextState.relay_a,
          relay_b: nextState.relay_b,
          updated_by: nextState.updated_by,
          updated_at: nextState.updated_at,
        },
        { onConflict: "room_id" }
      );
    }
    if (this.mode === "supabase-native") {
      this._sendNativeBroadcast("room_state", { state: nextState });
    }
    if (this.mode === "local-preview") {
      try {
        localStorage.setItem(`crochub_room_${this.roomId}`, JSON.stringify(nextState));
      } catch (_) {}
      if (this.localBC) {
        this.localBC.postMessage({ type: "room_state", state: nextState });
      }
    }
  }

  async sendMessage({ kind = "chat", content = "", payload = {} }) {
    const id =
      typeof crypto !== "undefined" && crypto.randomUUID
        ? crypto.randomUUID()
        : `msg-${Date.now()}-${Math.random().toString(16).slice(2)}`;

    const item = {
      id,
      room_id: this.roomId,
      sender_id: this.clientId,
      sender_name: this.presenceMeta.displayName || this.clientId,
      kind,
      content: String(content || ""),
      payload: payload || {},
      created_at: new Date().toISOString(),
    };

    this._ingestMessage(item);

    if (this.channel) {
      await this.channel.send({
        type: "broadcast",
        event: "chat_item",
        payload: { item },
      });
    }
    if (this.dbEnabled && this.supabase) {
      await this.supabase.from("croc_hub_messages").insert(item);
    }
    if (this.mode === "supabase-native") {
      this._sendNativeBroadcast("chat_item", { item });
    }
    if (this.mode === "local-preview") {
      try {
        const key = `crochub_msgs_${this.roomId}`;
        const list = this.messages.slice(-80);
        localStorage.setItem(key, JSON.stringify(list));
      } catch (_) {}
      if (this.localBC) {
        this.localBC.postMessage({ type: "chat_item", item });
      }
    }
    return item;
  }

  async sendTransferParticipantStatus({ transferId, status, detail, pct }) {
    const eventPayload = {
      transferId,
      clientId: this.clientId,
      displayName: this.presenceMeta.displayName || this.clientId,
      status, // "joining" | "completed" | "kicked" | "failed"
      detail: detail || "",
      pct: pct ?? 0,
      at: Date.now(),
    };

    if (this.cb.onTransferParticipant) {
      this.cb.onTransferParticipant(eventPayload);
    }
    if (this.channel) {
      await this.channel.send({
        type: "broadcast",
        event: "transfer_participant",
        payload: eventPayload,
      });
    } else if (this.mode === "supabase-native") {
      this._sendNativeBroadcast("transfer_participant", eventPayload);
    } else if (this.localBC) {
      this.localBC.postMessage({ type: "transfer_participant", payload: eventPayload });
    }
  }

  // ---------------------------------------------------------------------------
  // Internal State Helpers
  // ---------------------------------------------------------------------------
  _applyRoomState(incoming) {
    this.roomState = {
      relay_pass:
        incoming.relay_pass !== undefined ? String(incoming.relay_pass) : this.roomState.relay_pass,
      shared_code:
        incoming.shared_code !== undefined
          ? String(incoming.shared_code)
          : this.roomState.shared_code,
      relay_a: normalizeSlot(incoming.relay_a),
      relay_b: normalizeSlot(incoming.relay_b),
      updated_by: String(incoming.updated_by || ""),
      updated_at: incoming.updated_at || null,
    };
    if (this.cb.onRoomState) {
      this.cb.onRoomState(this.roomState);
    }
  }

  _ingestMessage(item, silent = false) {
    if (!item || !item.id) return;
    if (this.seenMessageIds.has(item.id)) return;
    this.seenMessageIds.add(item.id);
    this.messages.push(item);
    if (this.messages.length > 200) {
      this.messages.shift();
    }
    if (!silent && this.cb.onMessage) {
      this.cb.onMessage(item);
    }
  }

  _emitPeers() {
    if (this.cb.onPeers) {
      const arr = Array.from(this.peers.values());
      arr.sort((a, b) => String(a.displayName || "").localeCompare(String(b.displayName || "")));
      this.cb.onPeers(arr);
    }
  }

  _setStatus(mode, label) {
    if (this.cb.onStatus) {
      this.cb.onStatus({ mode, label, dbEnabled: this.dbEnabled });
    }
  }
}
