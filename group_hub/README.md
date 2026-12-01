# Croc Group Hub — Web Nhóm Chat & Điều phối Truyền File (`localhost`)

Module độc lập hoàn toàn (`group_hub/`), **không sửa đổi bất kỳ dòng code nghiệp vụ nào của `croc`**. Mỗi thành viên trong nhóm chạy ứng dụng trên `localhost` của máy mình và đồng bộ trực tiếp qua Internet bằng **Supabase**.

---

## 1. Tính năng chính

- **Nhóm Chat không giới hạn thành viên & Danh sách Online thời gian thực** (Supabase Presence + Broadcast + tùy chọn lưu lịch sử SQL).
- **Giới hạn cứng tối đa 2 Relay cho toàn nhóm (`Slot 1: Primary Relay A` & `Slot 2: Secondary Relay B`)**:
  - Tự động khởi chạy `croc relay --ws-listen ...` + `cloudflared tunnel`, tự bắt địa chỉ `wss://*.trycloudflare.com/ws` mới sinh ra và đăng thẳng lên nhóm chat.
  - Hỗ trợ nhập tay địa chỉ `wss://...` hoặc `IP:Port` và thu hồi slot khi máy giữ relay bị offline.
  - **Quan sát kết nối trực tiếp**: Đo độ trễ `RTT (ms)` và kiểm tra `/healthz` / TCP từ máy từng thành viên tới cả 2 Relay.
- **Cấu hình Supabase ngay trên giao diện Web**:
  - Điền `Supabase Project URL`, `Supabase Anon / Publishable Key`, `Mã Nhóm`, `Tên Hiển Thị` ngay trong nút **🔑 Cấu hình Supabase & Hệ thống**.
  - Có nút **🧪 Kiểm tra Kết nối Supabase**, xem/copy nhanh `schema.sql`, và **⚡ Mã Mời Nhanh (`crochub://v1/...`)** để 1 người cấu hình rồi gửi cho cả nhóm áp dụng trong 1 click.
- **Quản lý địa chỉ File Gửi & Thư mục Nhận dưới dạng Text**:
  - Kiểm tra đường dẫn tồn tại, tính tổng dung lượng gửi, lưu các đường dẫn mẫu hay dùng.
  - Tự động quét thư mục nhận phát hiện file bị ngắt giữa chừng **`.partial` + `.partial.crocmap`**, đọc nhị phân `CROCMAP1` hiển thị chính xác `%` đã tải được.
- **Thẻ Phiên Truyền 1-Click (`1 → 1` & `Fan-out 1 → N`) & Gửi Bù Resume**:
  - Người gửi bấm **Bắt đầu Gửi** $\rightarrow$ tự chạy `croc send` và đăng thẻ lên nhóm chat.
  - Các thành viên khác bấm **Nhận ngay** trên thẻ chat $\rightarrow$ tự chạy `croc` lưu về địa chỉ text đã đặt.
  - Nếu thành viên mạng chậm bị Relay kick khỏi phiên Fan-out, Web tự hiện nút **Đăng Thẻ Yêu cầu Sender Gửi Bù 1 → 1** để resume phần chunk còn thiếu.
- **Live CLI Console**: Xem câu lệnh `croc` thực tế, thanh tiến trình `%`, tốc độ truyền và luồng log `stdout/stderr` trực tiếp.

---

## 2. Cách chạy nhanh

### Cách 1: Chạy trực tiếp bằng Go (macOS / Linux / Windows)

```bash
# Trên macOS / Linux:
./group_hub/run.sh

# Hoặc chạy với cổng tùy chọn (ví dụ mở 2 máy ảo / 2 instance trên cùng 1 máy để test):
cd group_hub
go run . --addr 127.0.0.1:8787 --data-dir ./data-may1
```

Trên Windows PowerShell:

```powershell
.\group_hub\run.ps1
```

Sau khi chạy, trình duyệt sẽ tự mở tại `http://127.0.0.1:8787`.

### Cách 2: Build ra 1 file chạy độc lập cho mọi hệ điều hành (không cần cài Node/Python)

```bash
./group_hub/build_binaries.sh
# Xuất ra tại group_hub/dist/:
#   croc-hub-darwin-arm64
#   croc-hub-darwin-amd64
#   croc-hub-linux-amd64
#   croc-hub-linux-arm64
#   croc-hub-windows-amd64.exe
```

---

## 3. Hướng dẫn kết nối Supabase trong 30 giây

1. Tạo một project miễn phí trên [Supabase](https://supabase.com), vào **Project Settings → API** lấy:
   - `Project URL` (`https://xxxx.supabase.co`)
   - `anon` / `publishable` key
2. Mở giao diện Web `http://127.0.0.1:8787` $\rightarrow$ bấm **🔑 Cấu hình Supabase & Hệ thống** $\rightarrow$ dán `URL` + `Key` + đặt `Mã Nhóm` $\rightarrow$ bấm **Lưu**.
3. *(Tùy chọn nhưng khuyên dùng)*: Mở mục **Xem & Copy file SQL (`schema.sql`)** ngay trong hộp thoại cài đặt, dán vào **Supabase Dashboard → SQL Editor → Run** để lưu bền vững lịch sử chat & trạng thái 2 Relay khi tải lại trang. Nếu bỏ qua bước này, ứng dụng **vẫn tự động chạy qua Supabase Realtime (Broadcast + Presence)**.
4. Bấm **📋 Copy Mã Mời của Nhóm** (`crochub://v1/...`) gửi cho các thành viên khác dán vào ô **Áp dụng Mã Mời** là cả nhóm vào chung phòng ngay lập tức!
