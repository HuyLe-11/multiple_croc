# Đo hiệu năng croc trên 4 máy thật (Windows + macOS)

So sánh **bản cũ** và **bản mới** của croc qua 6 kịch bản, trên 4 máy ở các mạng khác nhau, nối với nhau qua Internet. Hai relay được đưa ra Internet bằng Cloudflare Quick Tunnel.

## Phân vai

| Máy | Vai trò | Lệnh |
|---|---|---|
| Máy 1 | Relay A, kiêm receiver **r2** cho fan-out | `relay-a` và (cửa sổ thứ 2) `receiver --slot r2` |
| Máy 2 | Relay B, kiêm receiver **r3** cho fan-out (r3 là receiver chậm, bị kick) | `relay-b` và (cửa sổ thứ 2) `receiver --slot r3` |
| Máy 3 | Sender | `sender` |
| Máy 4 | Receiver **r1** | `receiver --slot r1` |

Windows dùng `.\run.ps1 <lệnh>`, macOS dùng `./run.sh <lệnh>`. Cần Python 3; script tự cài `psutil` (để đo CPU/RAM/mạng) nếu thiếu.

## Kịch bản

| Kịch bản | Nội dung | Receiver |
|---|---|---|
| 01 | 1A single relay · 1B dual-relay dynamic · 1C dual-relay parity | r1 |
| 02 | dual-relay dynamic, **tắt relay B khi sender gửi được 30%**, rồi bật lại | r1 |
| 03 | relay A truy cập trực tiếp (IP:cổng) + relay B qua Cloudflare, dynamic và parity. **Chỉ chạy khi điền `relay_a_direct`** (máy 1 phải mở cổng 9009–9013) | r1 |
| 04 | fan-out 1→3 | r1, r2, r3 |
| 05 | fan-out 1→3, r3 bị giới hạn bằng `--sim-recv-rate 76800` nên bị relay kick, sau đó resume 1-1 cho r3 | r1, r2, r3 |
| 06 | dual-relay + fan-out 1→3 + tắt relay B @30% + kick r3 | r1, r2, r3 |

Mỗi trường hợp chạy với file **100 MiB, 500 MiB, 1 GiB** (tối đa 1 GB), cho cả bản cũ và bản mới. Đổi trong `shared.json` nếu cần.

Máy thật không giả lập được băng thông như `tc` trong bản Docker, nên kết quả phản ánh mạng thật của nhóm. Vì vậy kịch bản 01 chỉ còn 3 trường hợp (không chia đối xứng/bất đối xứng).

## Chuẩn bị (Hoàng làm 1 lần)

1. Build croc cho mọi hệ điều hành:
   ```bash
   test/benchmark_real/build_binaries.sh
   # -> test/benchmark_real/dist/croc-{old,new}-{windows-amd64.exe,darwin-arm64,darwin-amd64,linux-amd64}
   ```
   Gửi cho mỗi người đúng 2 file theo hệ điều hành của họ (bản cũ + bản mới).
2. Mỗi máy cài `cloudflared` (chỉ **máy 1 và máy 2** bắt buộc): https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/downloads/
3. Đồng bộ đồng hồ trên mọi máy (để ghép số liệu relay theo thời gian):
   Windows `w32tm /resync`, macOS `sudo sntp -sS time.apple.com`.

## Cấu hình

Trong thư mục này chạy `.\run.ps1 init` (hoặc `./run.sh init`) để tạo 2 file:

**`shared.json`**: giống hệt nhau trên cả 4 máy (Hoàng gửi cho cả nhóm):

```json
{
  "session": "doi-ten-phien-chung",
  "relay_pass": "doi-mat-khau-relay",
  "relay_a_url": "",
  "relay_b_url": "",
  "relay_a_direct": "",
  "relay_b_control_url": "",
  "control_token": "doi-token-dieu-khien",
  "scenarios": ["01", "02", "03", "04", "05", "06"],
  "sizes_mib": [100, 500, 1024],
  "reps": 1,
  "versions": ["old", "new"]
}
```

**`machine.json`**: riêng từng máy. **Để trống các đường dẫn rồi tự điền**:

```json
{
  "machine_name": "may1",
  "croc_old": "",
  "croc_new": "",
  "cloudflared": "",
  "relay_version": "new",
  "work_dir": ""
}
```

- `croc_old` / `croc_new`: đường dẫn tới 2 file croc, ví dụ `C:\\croc\\croc-old-windows-amd64.exe` hoặc `/Users/ten/croc/croc-old-darwin-arm64`.
- `cloudflared`: đường dẫn tới `cloudflared` (bắt buộc ở máy 1 và 2; máy 3 và 4 để trống).
- `work_dir`: nơi chứa file thử, để trống thì dùng `work/` cạnh script. Cần trống ít nhất 2 GB.
- (tuỳ chọn) `relay_ports`, `ws_port`, `control_port` nếu cổng mặc định `9009–9013`, `8080`, `8090` đã bị chiếm.

## Chạy (theo thứ tự)

1. **Máy 2** chạy `relay-b`. Script in ra 2 dòng:
   - `ĐỊA CHỈ RELAY B: wss://xxxx.trycloudflare.com/ws`: điền vào `relay_b_url` của `shared.json`.
   - `URL ĐIỀU KHIỂN RELAY B: https://yyyy.trycloudflare.com`: điền vào `relay_b_control_url`.
2. **Máy 1** cập nhật `shared.json` (có `relay_b_url`) rồi chạy `relay-a`. Script in `ĐỊA CHỈ RELAY A: wss://zzzz.trycloudflare.com/ws`: điền vào `relay_a_url`.
3. Hoàng gửi `shared.json` đã đủ 3 URL cho **cả 4 máy**. Máy 2 cũng phải có `relay_a_url`; nếu relay B đã chạy trước đó thì không cần khởi động lại.
4. Cùng lúc (không cần chính xác từng giây):
   - Máy 3: `sender`
   - Máy 4: `receiver --slot r1`
   - Máy 1 (cửa sổ thứ 2): `receiver --slot r2`
   - Máy 2 (cửa sổ thứ 2): `receiver --slot r3`

   Mã croc của từng bước được sinh từ `session`, nên sender và receiver tự gặp nhau theo đúng thứ tự. Ai vào trước sẽ chờ/thử lại. Máy 1 và máy 2 chỉ nhận file ở các kịch bản fan-out (04–06).
5. Giữ cửa sổ relay mở tới khi sender in `sender: hết kế hoạch.`

Kiểm tra danh sách bước trước khi chạy: `plan`. Bị ngắt giữa chừng thì chạy lại đúng lệnh: các bước đã xong được bỏ qua.

Lưu ý:
- Không cho máy ngủ trong lúc chạy.
- URL `trycloudflare.com` đổi mỗi lần chạy lại `relay-a`/`relay-b`. Nếu phải khởi động lại relay, cập nhật lại `shared.json` cho cả nhóm.
- Kịch bản 02 và 06: sender tự gọi URL điều khiển để tắt relay B khi đạt 30% và bật lại sau khi xong. Máy 2 không phải làm gì.
- Dữ liệu thử là file ngẫu nhiên, đi qua Internet và Cloudflare. Tổng lưu lượng khoảng 2 × (100 MiB + 500 MiB + 1 GiB) cho mỗi trường hợp, nhân số receiver.

## Lấy kết quả (Hoàng)

Mỗi máy có thư mục `results/<machine_name>/`:

| File | Nội dung |
|---|---|
| `sender.jsonl` | Mỗi bước: thời gian, tiến độ theo thời gian, CPU/RAM sender, RTT tới relay A/B, SHA-256 file gửi, thời điểm tắt relay B |
| `receiver-rN.jsonl` | Mỗi bước: thời gian, tiến độ, CPU/RAM receiver, byte mạng nhận, SHA-256 file nhận, có bị kick không |
| `relay-a-timeseries.jsonl`, `relay-b-timeseries.jsonl` | Mỗi giây: CPU/RAM tiến trình relay, byte mạng vào/ra |
| `relay-*.log`, `cloudflared-*.log` | Log để chẩn đoán |

Mọi người gửi thư mục `results/<machine_name>/` cho Hoàng. Hoàng chép cả 4 thư mục vào `test/benchmark_real/results/` rồi chạy:

```bash
python report_real.py
# -> results/croc_real_report.html
```

Trang HTML gồm bảng goodput bản cũ/bản mới theo kích thước file và biểu đồ cho: goodput, throughput p5/p50/p95/p99, tổng thời gian, thời gian tới byte đầu, RTT tới relay A/B, tỉ lệ byte qua relay B, CPU/RAM của relay, sender, receiver, thời gian hồi phục khi tắt relay B, chênh lệch hoàn tất giữa các receiver fan-out, thời điểm r3 bị kick.
