# Tài liệu Tổng hợp Kiến trúc, Luồng hoạt động & Chi tiết Kỹ thuật (Phục vụ Bảo vệ Bài tập)

> **Dự án:** Mở rộng `croc v11` hỗ trợ **Dual-Relay Parallel Transfer (Truyền song song qua 2 Relay + Failover)**, **1-to-N Fan-out (Phát tán 1→N kèm Bounded Ring Buffer & Kick/Resume)**, **WebSocket Bridge qua Cloudflare Tunnel**, **Web Chat Lobby**, và **Interactive Folder Picker**.  
> **Phạm vi đối chiếu:** Toàn bộ lịch sử phát triển từ nền upstream `67e2b110` (`v11.6.5+`) đến `HEAD` (`2e16ad20`), gồm `9.088+` dòng code mới/sửa đổi trong `src/` cùng hệ thống kiểm thử tự động, mô phỏng Docker/`tc` và benchmark mạng thực tế.

---

## 1. Bức tranh tổng thể & Tiến trình phát triển (Git History)

Trên nền `croc` gốc (chỉ truyền **1-1** qua **1 relay** TCP thuần, hoặc P2P/Tailcat), nhóm phát triển đã mở rộng hệ thống qua các mốc chính:

| Commit | Mốc phát triển | Nội dung kỹ thuật cốt lõi |
|---|---|---|
| `ca4e3bdd` | Khởi tạo kiến trúc cốt lõi (Phase 1–5) | WebSocket Transport + Bridge (`ws_bridge.go`, `ws.go`), Relay Metadata (`relay_meta.go`), Dual-Relay (`dual_relay.go`, `chunk_scheduler.go`, `chunk_bitmap.go`), 1→N Fan-out (`fanout.go`, `fanout_buffer.go`, `fanout_sender.go`, `fanout_receiver.go`), và hạ tầng mô phỏng Docker + `tc` (`test/simulation/`). |
| `58a317db` | `fix: bandwidth` | Điều chỉnh logic cửa sổ in-flight ban đầu trong `chunk_scheduler.go` để cải thiện băng thông chế độ `dynamic`. |
| `18a1b529` | Tối ưu Dual-Relay qua Tunnel RTT cao | Giải quyết triệt để điểm nghẽn `dynamic` chậm hơn `parity` qua Cloudflare Tunnel (12 lỗi/bottleneck: ước lượng BDP riêng từng relay, `ApplyAck` từ $O(N^2) \to O(N)$, gom 1 WebSocket message/chunk, chống mất cả relay khi 1 WS đứt, bỏ thăm dò Tailcat DERP khi bật dual-relay, tìm nhị phân offset thay map). |
| `d494e944` / `24c15851` | `feat: web chat lobby` | Thêm `src/lobby/lobby.go`: web server nhẹ dùng SSE (`EventSource`) giúp người gửi chia sẻ mã nhận/lệnh CLI và chat điều phối trước khi truyền Fan-out (`--chat`, `--chat-bind`). |
| `e9066f14` | `feat: interactive receive folder picker` | Thêm `src/termui/directory_picker.go`: giao diện cây thư mục TUI tương tác trực tiếp trên terminal khi người nhận không truyền `--out` (và không bật `--yes`/`--quiet`/`--stdout`). |
| `939138be` / `2e16ad20` | Real-world Benchmark & Đồng bộ | Bộ benchmark 4 máy thật qua Internet + Cloudflare Quick Tunnel (`benchmark_real/`) và tinh chỉnh đồng bộ luồng Fan-out. |

---

## 2. Kiến trúc tổng thể hệ thống

```mermaid
flowchart LR
    subgraph Sender["Sender (croc send)"]
        CLI_S["cli.go -> Client.Send()"]
        LOBBY["lobby.Server (SSE Chat, --chat)"]
        SCHED["reliableChunkScheduler<br/>(dynamic / parity + BDP Window)"]
    end

    subgraph RelayA["Primary Relay A (TCP 9009..9013)"]
        RA_META["Banner parts[3]: meta-v1:{peers, fanout}"]
        RA_FAN["FanoutManager + FanoutRingBuffer<br/>(Bounded RAM + Watchdog)"]
    end

    subgraph RelayB["Secondary Relay B (TCP 9019..9023)"]
        RB_WS["WebSocketBridge (:8080 /ws?port=)"]
        CF["Cloudflare Tunnel (wss://...trycloudflare.com/ws)"]
        RB_FAN["FanoutManager + FanoutRingBuffer"]
    end

    subgraph Receivers["Receivers (1..N)"]
        R1["Receiver #1..N<br/>(chunkBitmap + .partial + .crocmap)"]
        TUI["termui.PickDirectory()"]
    end

    CLI_S -->|"Control + Data Stream 0"| RA_META
    CLI_S -->|"Data Stream 1 + Standby Control"| CF --> RB_WS
    RA_FAN -->|"Fan-out Stream 0"| R1
    RB_WS -->|"Fan-out Stream 1"| R1
    LOBBY -.->|"URL chia sẻ code & lệnh"| R1
    R1 --- TUI
```

---

## 3. Chi tiết kỹ thuật từng phân hệ

### 3.1. Lớp Giao vận WebSocket & Khám phá Peer Relay (`src/comm/ws.go`, `src/tcp/ws_bridge.go`, `src/tcp/relay_meta.go`)

#### a) Vì sao cần WebSocket Bridge thay vì đọc trực tiếp trên `websocket.NetConn`?
- Trong giao thức `croc` gốc, relay dùng `SetReadDeadline` rất ngắn (ví dụ 5 ms ở cơ chế `earlyRoom` probe) để kiểm tra dữ liệu đến sớm.
- Trên `coder/websocket.NetConn`, khi hết `ReadDeadline`, ngữ cảnh stream nội bộ bị hủy và **đóng vĩnh viễn kết nối WebSocket**.
- **Giải pháp (`src/tcp/ws_bridge.go`):** Triển khai `WebSocketBridge` lắng nghe HTTP/WS tại `--ws-listen` (ví dụ `127.0.0.1:8080`):
  - Endpoint `/healthz`: health check trả `200 ok`.
  - Endpoint `/ws?port=<port>` (hoặc mặc định port đầu tiên `controlPort`): kiểm tra whitelist `allowedPorts`, mở kết nối TCP loopback tới `dialHost:port` của chính relay local, sau đó `io.CopyBuffer` 2 chiều với buffer `64 KiB` mỗi chiều. Nhờ lớp đệm loopback TCP này, `SetReadDeadline` chỉ tác động lên socket TCP nội bộ mà không làm hỏng kết nối WebSocket bên ngoài.
  - Ping giữ kết nối mỗi `30s` (`wsBridgePingInterval`, timeout `10s`) ở cả bridge và client (`defaultWSPingInterval = 30s` trong `src/comm/ws.go`) nhằm tránh ngưỡng ngắt idle ~100 giây của Cloudflare Proxy/Tunnel.
  - Giới hạn frame tối đa: `65 MiB` (`maxWSFrameLimit` / `maxWebSocketBridgeMessage`).

#### b) Tối ưu 1 WebSocket Message cho mỗi `croc` Frame (`src/comm/comm.go`)
- Mỗi frame `croc` gồm `[4B MAGIC_BYTES "croc"][4B LittleEndian length][payload]`.
- Trên TCP thuần, `net.Buffers{header[:], b}.WriteTo(conn)` dùng syscall `writev` (scatter-gather) nên gửi thành 1 gói.
- Nhưng trên `*wsNetConn` (không phải `*net.TCPConn`), `net.Buffers.WriteTo` fallback thành **2 lần gọi `Write()` tách biệt** → tạo ra **2 WebSocket message** (1 message 8 byte + 1 message 32 KiB), gây gấp đôi overhead frame, flush và TLS record qua tunnel.
- **Giải pháp (`writeCoalesced` + `coalesceBufferPool`):** Kiểm tra `if _, messageOriented := c.connection.(*wsNetConn); messageOriented`, dùng `sync.Pool` (pre-alloc `72 KiB`) gộp `header` + `b` thành đúng **1 lần `Write()` = 1 WebSocket binary message**.

#### c) Quảng bá năng lực Relay tương thích ngược (`src/tcp/relay_meta.go`)
- Trong handshake relay gốc, server trả về chuỗi ngăn cách bởi `|||`: `<banner>|||<ipaddr>|||<capability>`.
- Hệ thống mở rộng thêm trường thứ 4 (`parts[3]`) có tiền tố `meta-v1:` chứa JSON `RelayMeta`:
  - `peers`: danh sách địa chỉ relay phụ (`--peers`).
  - `fanout`, `fanoutMaxReceivers`, `fanoutBufferBytes`: năng lực fan-out của relay.
  - `wsPublicURL`: hoặc dùng tạm để mang chuỗi `ok:<peerID>` cho fan-out receiver khi admission.
- Khi tất cả trường đều rỗng (`meta.IsZero()`), relay **bỏ qua phần thứ 4**, đảm bảo tương thích 100% với `croc` client/relay cũ.

---

### 3.2. Phần 1: Dual-Relay Parallel Transfer & Failover (`src/croc/dual_relay.go`, `chunk_scheduler.go`, `chunk_bitmap.go`)

#### a) Luồng thiết lập Dual-Relay (Negotiation & Fallback)
```mermaid
sequenceDiagram
    participant S as Sender (Client)
    participant RA as Primary Relay A
    participant RB as Secondary Relay B
    participant R as Receiver (Client)

    S->>RA: Kết nối Control + mở N kênh Data (relayID=0)
    R->>RA: Kết nối Control + mở N kênh Data (relayID=0)
    R->>S: TypeRecipientReady (Features: ["dual-relay-v1"])
    S->>RB: Probe latency song song các ứng viên (--relay2 + RA peers)
    Note right of S: Timeout probe: TCP 2s / WS 6s<br/>Connect timeout: TCP 5s / WS 20s
    S->>RB: Mở Standby Control Room (secondaryRoom)
    S-->>R: Gửi TypeMultiRelayOffer (qua Control Relay A)
    par Mở song song Data Channels tới RB (max 4 port)
        S->>RB: Mở K kênh Data (secondaryRoom-0..k)
        R->>RB: Kết nối Standby Control + K kênh Data
    end
    R-->>S: Gửi TypeMultiRelayAck (Accepted=true)
    S->>R: Truyền chunk song song qua Relay A (0) và Relay B (1)
```
- **Fallback an toàn:** Nếu receiver không hỗ trợ `dual-relay-v1`, không probe được relay B, hoặc bên nào lỗi kết nối relay B → gọi `warnDualRelayFallback` (in ở mức `Warnf` để luôn thấy trên CLI mặc định) và lặng lẽ tiếp tục truyền 1 relay bình thường.
- **Tắt Tailcat/DERP khi dùng Dual-Relay:** Trong `src/croc/tailcat_negotiation.go`, nếu `dualRelayRequested()` đúng thì bỏ qua `startTailcatPreparation`, tránh việc sender tự tải Tailscale DERP map cho file $\ge 128\text{ MiB}$.

#### b) Bộ lập lịch `reliableChunkScheduler` (`src/croc/chunk_scheduler.go`)
Hỗ trợ 2 chính sách (`--chunk-policy`):
1. **`parity` (Chẵn/Lẻ cứng):** Relay 0 lấy index chẵn (`0, 2, 4...`), Relay 1 lấy index lẻ (`1, 3, 5...`). Đơn giản nhưng nếu 1 relay chậm hơn, relay nhanh phải chờ ở cuối file (tốc độ $\approx 2 \times \min(B_A, B_B)$).
2. **`dynamic` (Hàng đợi động + Cửa sổ BDP chống Bufferbloat + Work-Stealing):**
   - **Cửa sổ In-flight riêng từng relay (`relayEstimator`):** Mỗi relay $r \in \{0, 1\}$ duy trì bộ ước lượng độc lập: `srtt` (EWMA $\frac{7 \cdot \text{sRTT} + \text{sample}}{8}$), `minRTT` (hết hạn sau `10s`), và `maxRate` (bộ lọc cực đại 10 mẫu gần nhất, mỗi mẫu đo tối thiểu $\max(100\text{ ms}, \text{minRTT})$ để tránh nhiễu burst ACK).
   - **Công thức tính cửa sổ:**
     $$\text{window}_r = \text{clamp}\left(\left\lceil \frac{\text{maxRate}_r \cdot \max(1\text{s},\ 2 \cdot \text{minRTT}_r,\ \text{sRTT}_r)}{\text{chunkSize}} \right\rceil,\ 32,\ 2048\right)$$
     - Sàn `32` chunks (`1 MiB`), khởi tạo `256` chunks (`8 MiB`), trần `2048` chunks (`64 MiB` cho đường tunnel độ trễ cao / Long Fat Network).
     - Hạng tử `sRTT` giúp cửa sổ trung tính (không bị co rút theo vòng xoáy) khi ACK trên control channel Relay A bị đội trễ do bufferbloat.
     - Tuân thủ **thuật toán Karn**: chỉ lấy mẫu RTT khi chunk hoàn tất `Send()` (`MarkSentFirstTime` đóng dấu `sentAt`) và **không phải** bản truyền lại hoặc bị steal (`!entry.retrans`).
   - **Work-Stealing có điều kiện (`stealTailFromSlowRelayLocked`):** Khi hết chunk mới và còn chunk chưa ACK trên relay kia, relay rảnh chỉ steal chunk của relay kia khi:
     $$\text{sRTT}_{\text{owner}} - \text{age} > \text{sRTT}_{\text{stealer}} \quad \text{hoặc} \quad \text{age} > 2 \cdot \text{sRTT}_{\text{owner}}$$
     Điều này tránh việc steal nhầm chunk sắp tới nơi (giảm tỷ lệ trùng chunk ở kịch bản RTT cao xuống ~0.9%).
   - **Tối ưu cấu trúc dữ liệu:**
     - Offset tăng dần dùng tìm kiếm nhị phân `slices.BinarySearch` thay vì `map[int64]int` (tiết kiệm cấp phát cho file 10 GiB: từ `23.4 MB / 1068 allocs` xuống `3.3 MB / 7 allocs`).
     - `applyCumulativeAckLocked` dùng con trỏ `cumApplied` tăng dần ($O(N)$ tổng thể thay vì quét lại từ chunk 0 ở mỗi ACK gây $O(N^2)$).
     - `inFlightForRelayLocked` đọc bộ đếm $O(1)$ trên `relayEstimator`.

#### c) Cơ chế ACK chọn lọc & Bitmap (`src/croc/chunk_bitmap.go`)
- Receiver duy trì `chunkBitmap` (1 bit/chunk). Mỗi khi nhận chunk (bỏ qua chunk trùng), receiver gọi `maybeSendChunkAck`: gửi `TypeChunkAck` theo ngưỡng gộp (`chunkAckBatchThreshold = 4` chunks hoặc `chunkAckMinInterval = 30 ms`).
- Cấu trúc `ChunkAckPayload`:
  - `CumChunk` (`cc`): chỉ số chunk liên tiếp đã nhận đủ từ 0.
  - `Bitmask` (`bm`): 64 bit tiếp theo `[CumChunk+1 .. CumChunk+64]`.
  - `AckedList` (`al`): danh sách các chunk out-of-order vượt quá cửa sổ 64 bit (tối đa `maxRecentAcked = 4096`; nếu tràn sẽ bật `ackOverflow` để quét bitmap báo đủ tối đa `16384` chỉ số, tránh head-of-line blocking).
  - `FailedRelay` (`fr`): `-1` nếu bình thường, hoặc `0`/`1` nếu receiver phát hiện mất hoàn toàn relay đó.

#### d) Failover 3 cấp độ không đứt phiên
1. **Đứt 1 kết nối WebSocket/TCP cục bộ (`RequeueConn`):** Khi 1 trong 4 kênh data trên relay gặp lỗi nhưng các kênh khác của relay đó vẫn sống (`remaining > 0`), sender chỉ đưa các chunk đang nằm trên `(relayID, workerID)` đó vào `retryQueue` chứ **không đánh dấu chết cả relay**.
2. **Chết toàn bộ Secondary Relay B (`markRelayDead(1)`):** Toàn bộ chunk in-flight trên Relay B được thu hồi qua `RequeueRelay(1)` và cấp phát lại ngay cho các worker trên Relay A. Ngoài ra `StartWatchdog` (`staleAfter = 1200 ms`) tự động phát hiện chunk kẹt trong socket buffer chết để requeue.
3. **Chết Primary Relay A (`promoteSecondaryControl`):** Vì Sender và Receiver đã giữ sẵn **Standby Control Channel** trên Relay B, khi đọc/ghi `c.connection(0)` lỗi, bên phát hiện gọi `promoteSecondaryControl(attempt, true)` để chuyển đổi nguyên tử (`promoteOnce`) `c.connection(0) = secondaryCtrl`, đánh dấu Relay A chết (`RequeueRelay(0)`), và gửi bản tin xác thực `TypeControlResume` kèm chữ ký **HMAC-SHA256** (`controlFailoverMAC` dùng khóa phiên `c.Key` với domain `"croc-control-failover-v1"`). Bên còn lại xác minh HMAC và lập tức chuyển sang dùng Relay B cho cả Control và Data.

---

### 3.3. Phần 2: 1-to-N Fan-out, Bounded Ring Buffer, Kick & 1-1 Resume (`src/tcp/fanout.go`, `fanout_buffer.go`, `fanout_sender.go`, `fanout_receiver.go`)

#### a) Mô hình Room & Multiplexing trên Relay
- Khác với chế độ 1-1 (relay chỉ ghép đôi 2 socket bằng `io.Copy`), ở chế độ Fan-out (`--receivers N`), relay nhận dạng tiền tố phòng `fanout:v1:`:
  - `fanout:v1:ctrl:sender:<baseRoom>:<base64url(FanoutRoomParams)>`: kênh điều khiển của Sender.
  - `fanout:v1:ctrl:recv:<baseRoom>`: kênh điều khiển của từng Receiver (relay cấp phát `peerID` tăng dần từ 1, trả qua admission `ok:<peerID>`).
  - `fanout:v1:data:sender:<baseRoom>`: 1 kênh đẩy dữ liệu từ Sender lên Relay.
  - `fanout:v1:data:recv:<baseRoom>:<peerID>`: mỗi Receiver mở kênh nhận dữ liệu riêng từ Relay.
- **Control Plane Multiplexing:** Relay đóng vai trò bộ ghép/tách khung 4 byte LittleEndian `[1B op][1B 0][2B peerID]` (`EncodeFanoutMuxFrame`):
  - `FanoutOpPeerJoined` (`0x01`), `FanoutOpPeerLeft` (`0x02`), `FanoutOpPeerKicked` (`0x03`), `FanoutOpPeerFrame` (`0x04`), `FanoutOpLockLobby` (`0x05`), `FanoutOpKickPeer` (`0x06`), `FanoutOpResetDataStream` (`0x07`).
- **Bảo mật 2 lớp (Zero-Knowledge Relay):**
  1. Mỗi Receiver thực hiện **PAKE v2 độc lập** với Sender thông qua `FanoutOpPeerFrame`, sinh khóa cặp `pairKey` riêng để nhận thông điệp điều khiển.
  2. Sau khi xác thực xong, Sender phát **khóa mã hóa nội dung chung 256-bit** (`contentKey`) qua bản tin `TypeGroupKey` được mã hóa bằng `pairKey` của từng người nhận.
  3. Khi truyền dữ liệu, Sender **chỉ đọc đĩa, nén và mã hóa AES-256-GCM đúng 1 lần** bằng `contentKey`; Relay chỉ lưu trữ và nhân bản ciphertext trong RAM mà không thể giải mã.

#### b) Luồng Lobby & Ràng buộc số người nhận
- Sender mở lobby đợi tối đa `--wait-timeout` (mặc định `60s`) cho đủ `--receivers N` hoàn thành PAKE + gửi `TypeRecipientReady`.
- Nếu hết giờ mà số receiver sẵn sàng $\ge$ `--min-receivers`, sender cắt các peer đang handshake dở, gửi `FanoutOpLockLobby` lên Relay (từ chối người đến muộn với lỗi `"fanout session already started"`) và bắt đầu phát file. Nếu $< \text{min-receivers}$ thì hủy phiên.

#### c) Bộ đệm vòng giới hạn RAM & Backpressure (`FanoutRingBuffer`)
- **Ngân sách bộ nhớ 2 tầng:**
  - `FanoutMemoryBudget`: dùng `atomic.Int64` CAS khóa tổng RAM toàn tiến trình relay dưới `--fanout-max-memory` (mặc định `256 MiB`).
  - `FanoutRingBuffer`: giới hạn từng phòng dưới `--fanout-buffer` (mặc định `16 MiB`).
- **Cơ chế hoạt động:**
  - Sender gửi frame dữ liệu `[1B kind][8B seq][ciphertext]` (`FanoutDataFrameChunk = 0x01`, `FanoutDataFrameEOF = 0x02`).
  - `Push` kiểm tra `usedBytes + frameSize <= maxBytes`; nếu đầy, gọi `notFull.Wait()` tạo **backpressure** làm chậm Sender lại mà không tăng RAM.
  - Mỗi subscriber giữ con trỏ `nextReadSeq` và `ackedSeq`. Khi receiver ghi xuống đĩa xong, nó gửi `FanoutDataFrameAck` (`0x03`: `[1B 0x03][8B ackedSeq LE][4B bytesDelta LE]`).
  - `evictLocked()` tính $\text{minSeq} = \min_{\text{sub}}(\min(\text{nextReadSeq}, \text{ackedSeq}))$ và giải phóng ngay các slot nhỏ hơn `minSeq`, đánh thức `notFull.Broadcast()`.

#### d) Watchdog Kick Receiver chậm & Cơ chế `.partial` + `.crocmap` để Resume 1-1
- `StartWatchdog` kiểm tra định kỳ mỗi subscriber **có backlog tồn đọng** (`nextSeq - ackedSeq >= 2` hoặc đã `streamEOF`, nhằm không phạt nhầm receiver khi sender đang bị backpressure):
  1. **Stall timeout (`--fanout-stall-timeout`, mặc định `15s`):** Không nhận được ACK mới quá ngưỡng → Kick ngay (áp dụng kể cả khi chỉ còn 1 receiver).
  2. **Minimum sliding rate (`--fanout-min-rate` / `--min-rate`, mặc định `256 KiB/s` trên cửa sổ `10s`):** Dùng `slidingRateWindow` tính tốc độ trung bình trượt; nếu thấp hơn ngưỡng và còn $> 1$ receiver (hoặc bật `--strict-min-rate`) → Kick.
- **Xử lý khi bị Kick:**
  - Relay xóa subscriber khỏi `FanoutRingBuffer` và gọi `evictLocked()` để giải phóng ngay RAM bị receiver chậm ghim lại, giúp các receiver nhanh chạy tiếp ở tốc độ tối đa.
  - Relay gửi thông báo out-of-band `croc-fanout-event-v1:<json>` xuống `recvCtrl` và `FanoutOpPeerKicked` lên `senderCtrl`.
  - Receiver bị kick gọi `savePartialAndFormatError`: `Sync()` file `<dest>.partial` và ghi file bitmap **`<dest>.partial.crocmap`** bằng hàm `SaveSidecar` với định dạng nhị phân **LittleEndian chuẩn hóa đa kiến trúc** (`arm64` / `x86` đọc chéo được cho nhau):
    `[8B "CROCMAP1"][8B fileSize][8B chunkSize][4B totalChunks][4B hashLen][hashBytes][8B * wordCount words]`.
  - **Tự động Resume 1-1 (`src/croc/receive_preflight.go`):** Khi chạy lệnh `croc` 1-1 thông thường sau đó ở cùng thư mục, `preflightReceiveFile` tự phát hiện `<dest>.partial` có kích thước khớp file gốc, đổi tên thành `<dest>`, đọc `<dest>.partial.crocmap` qua `LoadChunkBitmapSidecar` (kiểm tra magic, size, chunkSize, fileHash), trích xuất `MissingRanges()` để chỉ tải bù đúng phần chunk còn thiếu rồi xóa `.crocmap`.

---

### 3.4. Tích hợp Dual-Relay + 1-to-N Fan-out (Phase 4)
Khi chạy đồng thời `--dual-relay --receivers N`:
- Sender mở control & data channel trên cả Relay A và Relay B; gửi kèm `SecondaryRelay` và `SecondaryDataAddr` trong `TypeGroupKey`.
- Receiver mở 2 kênh data tới Relay A và Relay B, hợp nhất khung nhận qua channel `framesCh`.
- **Cộng gộp tín dụng tốc độ (Aggregate Credit):** Khi nhận chunk từ một relay và là chunk mới (`newlyMarked`), receiver gửi thêm gói ACK byte (`seq=0, bytesDelta`) sang relay còn lại để watchdog của cả 2 relay đo đúng **tổng tốc độ thực tế** của receiver thay vì đánh giá sai trên 1 nhánh.
- **Đồng bộ Kick (`FanoutOpPeerKicked`):** Khi bất kỳ relay nào kick `peerID`, Sender nhận thông báo và lập tức gửi `FanoutOpKickPeer` sang relay còn lại để ngắt đồng bộ trên cả 2 relay.
- **Failover cho Fan-out:** Ở hàm `streamDualFanoutFileData`, Sender dùng `reliableChunkScheduler` để chia chunk qua `primaryData` và `secondaryData`, đánh dấu `sentOnRelay1[chunkIdx]`. Nếu Relay B chết giữa chừng (`secondaryDead` hoặc receiver gửi `TypeChunkAck` báo `FailedRelay=1`), Sender đối chiếu `ackedBitmap` của từng receiver đang hoạt động và dùng `pushSpecificFanoutChunks` phát bù mọi chunk mà Relay B chưa giao kịp sang Relay A.

---

### 3.5. Các tính năng hỗ trợ người dùng & Giao diện (Phase 6)

#### a) Web Chat Lobby (`src/lobby/lobby.go`)
- Kích hoạt bằng `--chat` (và tùy chọn `--chat-bind`, mặc định `0.0.0.0:0`) trong lệnh `croc send --receivers N` (yêu cầu chế độ fan-out `FanoutReceivers > 1 || FanoutMode`).
- Khởi chạy HTTP server nội bộ phục vụ 3 route dưới `/lobby/<16-byte-random-hex>/`:
  - `GET /lobby/<room>`: trang web dark-mode hiển thị Receive Code, CLI command đầy đủ (có nút Copy) và khung chat.
  - `GET /lobby/<room>/events`: luồng **Server-Sent Events (SSE)** đẩy tin nhắn real-time tới các trình duyệt kết nối.
  - `POST /lobby/<room>/message`: nhận JSON `{name, text}` (giới hạn body `4096B`, name `40`, text `2000`), gắn timestamp và broadcast tới toàn bộ client SSE.
- Tự động lấy địa chỉ LAN IPv4 (`firstLANIP()`) khi bind `0.0.0.0` để in ra URL cho máy khác cùng mạng truy cập.

#### b) Interactive Receive Folder Picker (`src/termui/directory_picker.go`)
- Khi người nhận chạy `croc` mà **không truyền `--out`** và không ở chế độ không tương tác (`--yes`, `--quiet`, `--stdout`), `selectReceiveDirectory` (áp dụng cho cả `receive` lẫn `receiveStored` trong `src/cli/store.go`) gọi `termui.PickDirectory()`.
- Kiểm tra `term.IsTerminal` cho cả stdin/stdout; nếu là TTY thật sẽ chuyển stdin sang raw mode (`term.MakeRaw`) và vẽ cây thư mục hệ thống từ root (`/` hoặc ổ đĩa hiện tại trên Windows):
  - `Up/Down`: di chuyển qua các node đang hiển thị (`visible()`).
  - `Right`: tải lazy (`os.ReadDir`) và mở rộng thư mục con.
  - `Left`: thu gọn thư mục hoặc lùi lên thư mục cha (`moveToParent`).
  - `Enter`: chọn thư mục hiện tại và gọi `os.Chdir` trước khi lưu file; `q` / `Ctrl+C`: hủy (`ErrDirectorySelectionCancelled`).

---

## 4. Tổng hợp Cờ lệnh (CLI Flags) & Tham số Cấu hình mới

| Nhóm lệnh | Cờ lệnh / Biến môi trường | Mặc định | Ý nghĩa |
|---|---|---|---|
| **Relay** (`croc relay`) | `--peers` / `CROC_PEERS` | `""` | Danh sách địa chỉ peer relay (TCP hoặc `ws(s)://...`) quảng bá trong `meta-v1`. |
| | `--ws-listen` / `CROC_WS_LISTEN` | `""` | Địa chỉ lắng nghe HTTP/WebSocket bridge (ví dụ `127.0.0.1:8080`). |
| | `--fanout-buffer` / `CROC_FANOUT_BUFFER` | `16 MiB` | Giới hạn RAM tối đa cho mỗi phòng fan-out. |
| | `--fanout-max-memory` / `CROC_FANOUT_MAX_MEMORY` | `256 MiB` | Tổng ngân sách RAM cho toàn bộ các phòng fan-out trên relay. |
| | `--fanout-max-receivers` | `8` | Số receiver đồng thời tối đa mỗi phòng fan-out. |
| | `--fanout-min-rate` | `256 KiB/s` | Tốc độ tối thiểu trước khi watchdog kick receiver chậm. |
| | `--fanout-rate-window` | `10s` | Cửa sổ trượt đo tốc độ receiver. |
| | `--fanout-stall-timeout` | `15s` | Thời gian tối đa cho phép receiver ngừng gửi ACK. |
| **Sender** (`croc send`) | `--dual-relay` | `false` | Bật truyền song song qua 2 relay. |
| | `--relay2` / `CROC_RELAY2` | `""` | Chỉ định trực tiếp địa chỉ relay phụ (thay hoặc bổ sung `--peers`). |
| | `--chunk-policy` | `dynamic` | Chính sách chia chunk (`dynamic` hoặc `parity`). |
| | `--receivers`, `--min-receivers`, `--wait-timeout` | `1`, `1`, `60s` | Cấu hình phòng chờ 1-to-N fan-out. |
| | `--min-rate`, `--strict-min-rate` | `256 KiB/s`, `false` | Ngưỡng kick receiver chậm (áp dụng cả người cuối nếu bật strict). |
| | `--chat`, `--chat-bind` | `false`, `0.0.0.0:0` | Bật web chat lobby cho phiên fan-out. |
| **Global / Receiver** | `--fanout` | `false` | Tham gia phiên fan-out với vai trò receiver. |
| | `--no-local` | `false` | Tắt local relay và dò tìm multicast LAN. |
| | `--out` | `"."` | Chỉ định thư mục lưu và bỏ qua interactive folder picker. |
| | `--sim-recv-rate` | `0` | Giả lập giới hạn băng thông nhận (bytes/s) phục vụ test kick/resume. |

---

## 5. Kết quả Kiểm thử, Mô phỏng & Đánh giá Thực nghiệm

### 5.1. Kiểm thử đơn vị & Tích hợp (`go test`)
Các test suite mới được xây dựng để kiểm chứng từng tầng:
- `src/comm/ws_test.go`, `src/comm/ws_frame_test.go`: chuẩn hóa URL WS, ping/bridge, và chứng minh `writeCoalesced` chỉ gửi đúng 1 WebSocket binary message cho mỗi frame `croc`.
- `src/tcp/ws_bridge_test.go`: kiểm chứng `RelayMeta` tương thích ngược và bridge WS→TCP.
- `src/croc/dual_relay_test.go`, `src/croc/chunk_scheduler_window_test.go`: kiểm chứng `chunkBitmap`/`.crocmap`, thuật toán BDP window & Karn, `ApplyAck` $O(N)$, work-stealing, fallback 1 relay, failover khi chết Relay B và Control Failover HMAC khi chết Relay A, cùng kiểm tra không gọi Tailcat DERP khi bật dual-relay.
- `src/croc/fanout_test.go`: kiểm chứng Fan-out nhanh, backpressure giữ RAM $\le$ `--fanout-buffer`, kick receiver chậm + resume 1-1 qua `.partial` + `.crocmap`, và kịch bản kết hợp Dual-Relay + Fan-out + Failover + Kick.
- `src/lobby/lobby_test.go`, `src/termui/directory_picker_test.go`: kiểm chứng SSE web chat lobby và điều hướng cây thư mục TUI.

### 5.2. Mô phỏng Docker + Linux `tc` HTB & Cloudflare Tunnel (`test/simulation/`)
Trên cụm 7 container Alpine (`relay-a`, `relay-b`, `sender`, `receiver-1..4`) kết hợp CLI native macOS:
1. **Băng thông Dual-Relay (file 12 MiB, `tc` HTB):**
   - Single Relay (`12 Mbps`): `9930 ms` → `9.67 Mbps` (`1.21 MiB/s`).
   - Dual-Relay đối xứng (`12+12 Mbps`, `dynamic`): `5446 ms` → **`17.63 Mbps` (tăng 1.82×)**.
   - Dual-Relay bất đối xứng (`24+6 Mbps`): `parity` đạt `9324 ms` (`10.30 Mbps`, bị nghẽn bởi nhánh `6 Mbps`); `dynamic` đạt `4239 ms` (**`22.65 Mbps`, nhanh gấp 2.20× so với `parity`**).
2. **Failover giữa phiên (file 16 MiB):** Tắt nóng container `relay-b` ở giây `1.2` → `reliableChunkScheduler` thu hồi chunk đang bay, chuyển qua `relay-a`, SHA-256 khớp 100%.
3. **Cloudflare Quick Tunnel Mode (b) (file 4 MiB):** Primary Relay A chạy trực tiếp trên máy thật + Secondary Relay B qua `wss://*.trycloudflare.com/ws` → hoàn tất `3076 ms`, SHA-256 khớp 100%.
4. **Fan-out Bounded Buffer (1→4, file 16 MiB, buffer 4 MiB):** RAM RSS tiến trình relay ổn định ở `38 MiB`, buffer không vượt `4 MiB`, 4 receiver hoàn tất `1477 ms`.
5. **Fan-out Kick & 1-1 Resume (1→3, file 12 MiB):** `receiver-3` bị bóp tốc độ xuống `~76.5 kB/s < 262.1 kB/s` bị kick ở `5.7%`, lưu `.partial` + `.crocmap` (`72 B`), sau đó resume 1-1 tải bù `94.3%` hoàn tất khớp SHA-256.
6. **Kết hợp Dual-Relay + 1→3 Fan-out + Kill Relay B + Kick `receiver-3`:** `receiver-3` bị kick đồng bộ trên cả 2 relay; `receiver-1` và `receiver-2` nhận bù phần chunk từ Relay B qua Relay A và khớp SHA-256 100%.

### 5.3. Bộ Benchmark trên Mạng Thực tế 4 Máy (`benchmark_real/`)
- Triển khai qua 4 máy vật lý (Windows + macOS) qua Internet với Cloudflare Quick Tunnel, chạy tuần tự tự động qua `bench_real.py` (tạo payload ngẫu nhiên `100 MiB`, `500 MiB`, `1024 MiB`), đo tài nguyên `psutil` mỗi giây (CPU/RAM/Net I/O) và xuất báo cáo HTML tổng hợp (`report_real.py`).

---

## 6. Bộ câu hỏi phản biện thường gặp & Gợi ý trả lời khi bảo vệ

1. **Hỏi: Tại sao không chạy `croc` trực tiếp qua `websocket.NetConn` mà phải làm thêm cầu nối TCP loopback (`ws_bridge.go`) trên Relay B?**  
   *Trả lời:* Vì `croc` gốc sử dụng `SetReadDeadline` cực ngắn (5 ms) để thăm dò dữ liệu đến sớm. Trên `websocket.NetConn`, quá hạn đọc sẽ hủy context của WebSocket và đóng chết kết nối luôn. Đưa qua `WebSocketBridge` nối loopback TCP giúp `SetReadDeadline` chỉ tác động lên socket TCP cục bộ, còn kết nối WebSocket bên ngoài vẫn sống bền vững (kết hợp Ping 30 s chống idle timeout 100 s của Cloudflare).

2. **Hỏi: Vì sao chế độ `dynamic` ban đầu lại chậm hơn `parity` khi chạy qua Cloudflare Tunnel, và nhóm đã khắc phục thế nào?**  
   *Trả lời:* Ban đầu `dynamic` giới hạn cứng cửa sổ tối đa `256` chunks (`8 MiB`) và dùng chung một `sRTT` cho cả 2 relay. Khi đi qua tunnel (RTT vòng ACK lên tới `0.7–1.5 s` do ACK đi qua control channel của Relay A), trần $8\text{ MiB} / 0.7\text{ s}$ khóa tốc độ mỗi relay ở ~11–12 MB/s. Nhóm đã tách `relayEstimator` riêng cho từng relay, nâng cửa sổ theo BDP $\text{rate} \times \max(1\text{s}, 2\cdot\text{minRTT}, \text{sRTT})$ (tối đa `2048` chunks = `64 MiB`), áp dụng thuật toán Karn, sửa `ApplyAck` từ $O(N^2) \to O(N)$, và gộp header+payload thành 1 WebSocket message/chunk (`writeCoalesced`).

3. **Hỏi: Nếu Primary Relay A chết hẳn giữa lúc truyền Dual-Relay thì phiên có bị sập không?**  
   *Trả lời:* Không. Khi thiết lập Dual-Relay, cả Sender và Receiver đều giữ một **Standby Control Channel** trên Relay B. Khi kênh control Relay A lỗi, `promoteSecondaryControl` tự động kích hoạt chuyển quyền điều khiển sang Relay B, xác thực bằng `TypeControlResume` kèm **HMAC-SHA256** (dùng khóa phiên `c.Key`), đồng thời `RequeueRelay(0)` chuyển toàn bộ chunk đang kẹt trên Relay A sang cho các worker của Relay B phát tiếp.

4. **Hỏi: Ở chế độ 1→N Fan-out, làm sao Relay đảm bảo bảo mật Zero-Knowledge mà vẫn không phải giải mã/mã hóa lại cho N người nhận?**  
   *Trả lời:* Tách làm 2 lớp khóa: mỗi Receiver thực hiện PAKE v2 riêng với Sender để tạo `pairKey` độc lập (nhờ multiplexer `FanoutOpPeerFrame` trên relay), sau đó Sender phát chung một khóa nội dung 256-bit `contentKey` (`TypeGroupKey`) được bọc riêng trong `pairKey` của từng người. Dữ liệu file chỉ được Sender mã hóa AES-256-GCM **1 lần** bằng `contentKey`; Relay chỉ giữ ciphertext trong `FanoutRingBuffer` và nhân bản ra các socket nhận nên không thể đọc trộm nội dung.

5. **Hỏi: Nếu trong nhóm N người nhận có 1 người mạng quá chậm (hoặc treo máy), tại sao không làm chậm cả nhóm và không gây tràn RAM Relay?**  
   *Trả lời:* Nhờ 2 cơ chế kết hợp: (1) `FanoutRingBuffer` khóa cứng dung lượng RAM phòng (mặc định 16 MiB) và tổng RAM toàn relay (mặc định 256 MiB), dùng `sync.Cond` tạo backpressure; (2) Watchdog giám sát tốc độ trượt (`slidingRateWindow`) và thời gian ngừng ACK (`stallTimeout`). Nếu người nhận chậm dưới `--fanout-min-rate` hoặc treo quá hạn (khi có backlog), Relay lập tức **kick** người đó và giải phóng buffer (`evictLocked()`), trả lại tốc độ tối đa cho nhóm nhanh. Người bị kick vẫn giữ file `<dest>.partial` và bitmap `.crocmap` (định dạng LittleEndian) để chạy resume 1-1 bù đúng phần còn thiếu.
