# Bài tập RabbitMQ: Thông báo đăng ký môn

Project sử dụng **Python + thư viện `pika`** để dễ đọc, dễ review và dễ trình bày báo cáo.

## Kiến trúc hệ thống

Sử dụng mô hình **Publish/Subscribe (`fanout` exchange)** của RabbitMQ:
- **`dang_ky.py` (Producer)**: Gửi thông báo đăng ký môn lên exchange `dang_ky_mon_exchange` (`fanout`, `durable=True`) với thuộc tính `delivery_mode=2` (**message persistent**), đồng thời lưu lịch sử vào `lich_su_thong_bao.json` để có thể **gửi lại thông báo cũ** với cùng `ma_thong_bao`.
- **3 Consumer** lắng nghe trên **3 queue `durable=True` riêng biệt**, bật **ack thủ công (`auto_ack=False`)**:
  1. `email_service.py` (`email_queue`): In `"Đã gửi email cho SV..."`.
  2. `hoc_phi_service.py` (`hoc_phi_queue`): Cộng `số tín chỉ × đơn giá tự chọn`, in tổng tiền theo sinh viên.
  3. `thoi_khoa_bieu_service.py` (`thoi_khoa_bieu_queue`): Thêm môn vào danh sách của sinh viên và in danh sách môn.

Mỗi thông báo JSON gồm 4 trường theo yêu cầu:
```json
{
  "ma_thong_bao": "TB-A1B2C3D4",
  "ma_sinh_vien": "SV001",
  "ma_mon": "KTPM",
  "so_tin_chi": 3
}
```

## Cách chạy

### 1. Khởi động RabbitMQ (Docker)
```powershell
docker compose up -d
```
Management UI: http://localhost:15672 (tài khoản/mật khẩu: `guest` / `guest`).

### 2. Cài đặt thư viện Python
```powershell
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt
```

### 3. Chạy 4 chương trình (trên 4 terminal)
- Terminal 1 — **Email**:
  ```powershell
  .venv\Scripts\python email_service.py
  ```
- Terminal 2 — **Học phí** (có thể nhập đơn giá khi chạy hoặc truyền `--don-gia`):
  ```powershell
  .venv\Scripts\python hoc_phi_service.py --don-gia 500000
  ```
- Terminal 3 — **Thời khóa biểu**:
  ```powershell
  .venv\Scripts\python thoi_khoa_bieu_service.py
  ```
- Terminal 4 — **Đăng ký** (menu tương tác để gửi mới hoặc gửi lại thông báo cũ):
  ```powershell
  .venv\Scripts\python dang_ky.py
  ```
  Hoặc gửi nhanh qua CLI:
  ```powershell
  .venv\Scripts\python dang_ky.py --sv SV001 --mon KTPM --tin-chi 3
  .venv\Scripts\python dang_ky.py --resend TB-A1B2C3D4
  ```

### Tùy chọn hỗ trợ kiểm thử khi trả lời 5 câu hỏi
Cả 3 consumer đều hỗ trợ thêm 2 cờ tùy chọn:
- `--no-dedup`: Tắt kiểm tra trùng `ma_thong_bao` (để quan sát hậu quả nếu gửi lại thông báo cũ mà không chống trùng).
- `--delay <giây>`: Tạo độ trễ trước khi gọi `basic_ack` (để test tắt consumer giữa chừng và quan sát RabbitMQ gửi lại message chưa ack).

## Chạy kiểm thử tự động
```powershell
.venv\Scripts\python -m unittest test_project.py -v
```
