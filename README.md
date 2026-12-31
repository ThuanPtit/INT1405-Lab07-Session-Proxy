# LAB 07 — Client-Centric Session Proxy Simulator

## 1. Thông tin trường, khoa và sinh viên

- **Khoa:** Công nghệ Thông tin 2
- **Trường:** Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh
- **Mã sinh viên:** N23DCCN059
- **Họ và tên:** Lê Bá Thuần
- **Email:** n23dccn059@student.ptithcm.edu.vn

## 2. Thông tin học phần

- **Mã học phần:** INT1405
- **Tên học phần:** Hệ thống Phân tán (Distributed Systems)

## 3. Bài giảng

Lecture 07 – Consistency Models in Distributed Systems.

> Lưu ý: một số bản slide cũ hoặc tài liệu thực hành có thể xếp nội dung này cùng với Lecture 06 (Consistency and Replication).

## 4. Chương sách

Tanenbaum & van Steen – Chapter 7 (Sections 7.1–7.5).

## 5. Chủ đề kiến thức

Client-Centric Consistency: đảm bảo tính nhất quán phiên làm việc (Read-Your-Writes, Monotonic Reads) thông qua Session Vector; phát hiện và phục hồi replica bị lỗi thời.

## 6. Mô tả bài tập được giao

Xây dựng Client Proxy nằm giữa ứng dụng Client và ba kho dữ liệu được sao chép S1, S2, S3.

Proxy phải theo dõi Session Vector:

- `V_read`
- `V_write`

Đảm bảo:

- Monotonic Reads.
- Read-Your-Writes.
- Phát hiện Replica bị lỗi thời.
- Lấy các write-set còn thiếu.
- Phục hồi và đồng bộ Replica.

**Sản phẩm cần nộp:** mã nguồn mô phỏng Proxy và Replica; nhật ký phục hồi Replica bị lỗi thời; báo cáo thiết kế.

**Rubric:**

- Session Vector Tracking & Validation Logic: 40%.
- Monotonic Reads & Read-Your-Writes Enforcement: 30%.
- Stale Replica Write-Set Fetching & Recovery: 20%.
- Documentation & Design Report: 10%.

## 7. Mục tiêu bài tập

- Hiện thực **Middleware Session Proxy** giữa client và 3 replica S1, S2, S3 (chạy như 3 TCP socket server thật, cổng 8401–8403).
- Theo dõi `V_write` (những gì client đã ghi) và `V_read` (phiên bản mới nhất client đã thấy) theo từng `client_id`.
- Trước khi trả dữ liệu đọc, kiểm định `Clock(S_k) >= V_required`; nếu replica stale → **tự động kéo Write-Set còn thiếu** (`FETCH_WRITES` + `APPLY_WRITES`) rồi mới đọc.
- Ghi log rõ từng bước phục hồi để làm minh chứng.

## 8. Công nghệ sử dụng

| Thành phần | Công nghệ                                                                   |
| ---------- | --------------------------------------------------------------------------- |
| Ngôn ngữ   | Python 3 (đã kiểm thử Python 3.11.16)                                       |
| Thư viện   | Chỉ thư viện chuẩn: `socket`, `threading`, `json`, `unittest`               |
| Giao tiếp  | TCP `127.0.0.1:8401` (S1), `8402` (S2), `8403` (S3) — JSON RPC theo kết nối |

**Kiến trúc & cơ chế:**

```
[ Client ]
    │  (Write / Read request)
    ▼
┌──────────────────────────────────────────────────────────┐
│              Client-Centric Session Proxy                │
│  - Theo dõi Session Vectors: V_read, V_write             │
│  - Kiểm định Vector Clock: S_k Clock >= V_session ?      │
│  - Tự động Stale Replica Recovery (Fetch Write Set)      │
└────────────┬──────────────────┬──────────────────┬───────┘
             │                  │                  │
      ┌──────▼─────┐     ┌──────▼─────┐     ┌──────▼─────┐
      │ Replica S1 │     │ Replica S2 │     │ Replica S3 │
      │ Clock/Store│     │ Clock/Store│     │ Clock/Store│
      └────────────┘     └────────────┘     └────────────┘
```

- **Replica Clock:** mỗi `S_k` giữ vector `(c1, c2, c3)`; khi `S_k` nhận ghi mới, `c_k += 1`; khi nhận Write-Set từ nơi khác thì hợp nhất `max` từng thành phần.
- **Session Vectors:** `V_write` = hợp nhất clock của các write client đã ghi; `V_read` = hợp nhất clock của replica tại mỗi lần client đọc.
- **Quan hệ `clock_a >= clock_b`:** mọi thành phần `a[i] >= b[i]`.
- **Đọc:** `READ_YOUR_WRITES` cần `Clock(S_k) >= V_write`; `MONOTONIC_READS` cần `Clock(S_k) >= V_read`. Nếu chưa đạt → stale → `FETCH_WRITES(since_clock = clock hiện tại của S_k)` từ các replica khác → `APPLY_WRITES` → **kiểm tra lại** `Clock(S_k)`; nếu vẫn chưa đạt → raise `Validation/ConsistencyError` và **không** in "Guarantee Preserved".
- **Hợp nhất Write-Set không ghi đè mù:** replica chỉ thay `store[key]` khi write mới **trội hơn** theo vector clock (`clock_dominates`); nếu hai write **đồng thời** thì mọi replica chọn cùng bản thắng bằng khóa tie-break cố định `(seq, timestamp, origin_replica, write_id)` → kết quả áp dụng không phụ thuộc thứ tự quét replica.

**RPC dùng giữa Proxy và Replica:** `WRITE`, `READ`, `GET_CLOCK`, `FETCH_WRITES`, `APPLY_WRITES`.

## 9. Hướng dẫn cài đặt môi trường

1. Cài Python 3; kiểm tra `python --version`.
2. Không cần `pip install` gì.
3. Nếu dùng venv môn:

   ```powershell
   cd D:\HocPhan_2026-2027\CacHeThongPhanTan
   .\.venv\Scripts\Activate.ps1
   ```

4. Cổng 8401–8403 phải đang trống (không có tiến trình nào khác chiếm).

## 10. Hướng dẫn thực thi chương trình

```powershell
cd D:\HocPhan_2026-2027\CacHeThongPhanTan\baiTap\lab7_session_proxy

# 1) Demo: khởi động 3 replica TCP socket (8401-8403) + proxy, chạy 4 kịch bản
python run_demo.py

# 2) Bộ kiểm thử tự động (7 test)
python test_session_proxy.py
```

- Chạy nhanh: nhấp đúp `run_demo.bat` (chạy lần lượt `run_demo.py` rồi `test_session_proxy.py`).
- `run_demo.py` tự khởi động và tự dừng 3 replica server; không cần mở terminal riêng.

**Kết quả mong đợi khi thành công:**

- Demo chạy 4 kịch bản:
  1. `KỊCH BẢN 1: Kiểm thử Đảm bảo Read-Your-Writes` — ghi W1 vào S1, đọc R1 từ S2 (stale) → `[PROXY] Fetching missing Write Set W1 from S1 -> Applying to S2...` → trả `'Alice'`.
  2. `KỊCH BẢN 2: Kiểm thử Đảm bảo Monotonic Reads` — đọc ở S2, chuyển sang S3 stale → kéo W1, W2 → trả `'Busy'`.
  3. `KỊCH BẢN 3: Độc lập Phiên làm việc giữa các Client (Session Isolation)` — Bob có vector riêng.
  4. `KỊCH BẢN 4: Ghi đồng thời ở S2 và S1, đọc tại S3 (chống ghi đè mù)` — read trả `'NEW'` (bản ghi sau/được chọn theo tie-break), kết thúc bằng `[CLIENT] Read-Your-Writes Guarantee Preserved!`.
     Cuối cùng: `Toàn bộ giao tiếp Proxy <-> Replica đi qua TCP socket thật (ports 8401-8403).`
- Test: `Ran 7 tests in ... OK` (7 test: session vector, RYW + recovery, monotonic reads, session isolation, không ghi đè mù khi ghi đồng thời, apply write-set độc lập thứ tự, write nhân quả mới hơn luôn thắng).

**Lỗi thường gặp:**

| Triệu chứng                                 | Cách xử lý                                                                                    |
| ------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `OSError: [WinError 10048] ... 8401`        | Cổng bận (lần chạy trước chưa tắt) — đóng tiến trình python cũ hoặc chờ vài giây rồi chạy lại |
| `ModuleNotFoundError: replica`              | Chưa `cd` vào `lab7_session_proxy`                                                            |
| Lỗi in tiếng Việt trên PowerShell           | `chcp 65001`                                                                                  |
| Demo in ra thiếu dòng `Guarantee Preserved` | Lỗi thật (ConsistencyError) — xem log dòng `Recovery failed` phía trên                        |

## 11. Kết quả thực thi và ảnh chụp màn hình

Chương trình đã chạy thật trên máy (Python 3.11, Windows 11), ảnh chụp nằm trong `screenshots/`:

| Ảnh | Chạy lệnh gì | Kết quả thấy trong ảnh | File sinh ra |
| --- | --- | --- | --- |
| `screenshots/runDemo.png` | `python run_demo.py` | **KỊCH BẢN 3: Độc lập phiên làm việc giữa các Client** — mỗi client có Session Vector riêng (`Bob/S2` là `(0,0,2)`), proxy kéo write-set còn thiếu (`[PROXY] Fetching missing Write Set ... from S2 -> Applying to S3...`), `Read-Your-Writes Guarantee Preserved!`; **KỊCH BẢN 4: Ghi đồng thời ở S1/S2, đọc tại S3** — S3 có `Clock=(2,2,1)`, proxy kéo write-set từ S1/S2, `Read-Your-Writes Guarantee Preserved!`, kết thúc `[SYSTEM] Kiểm chứng: S3 trả 'NEW' đúng như write mới nhất của client.`; cuối cùng **`KẾT LUẬN THỰC NGHIỆM: 100% các kịch bản kiểm thử thành công`** và `Toàn bộ giao tiếp Proxy <-> Replica đi qua TCP socket thật (ports 8401-8403).` | `trace_output.log` |
| `screenshots/runTest.png` | `python test_session_proxy.py -v` | 7 test chạy qua socket thật: RYW (ghi ở S1, đọc S2 stale → proxy kéo write-set), Monotonic Reads (đọc S2 rồi S3 stale → kéo thêm), Session Vector của từng client, không ghi đè mù khi ghi đồng thời — cuối cùng **`Ran 7 tests in 0.003s` — `OK`** | `test_output.log` |

- `trace_output.log`: log demo 4 kịch bản; `test_output.log`: log 7 test.
- `run_demo.py` tự khởi động và dừng 3 replica (port 8401–8403), không sinh thêm file dữ liệu nào khác.

## 12. Dữ liệu mẫu, file sinh ra và kết quả kiểm tra

Đã chạy lại khi hoàn thiện: `python test_session_proxy.py` → **Ran 7 tests — OK**. `python run_demo.py` đã chạy trước đó (log `trace_output.log`, ảnh `screenshots/runDemo.png`).

| File | Dữ liệu mẫu | Sinh ra khi chạy | Có trên GitHub |
| --- | --- | --- | --- |
| `run_demo.py` | 4 kịch bản cố định với key mẫu: `Profile Name=Alice`, `Status=Busy`, `Balance=$500`, `shared_key=OLD` → một client khác ghi `shared_key=NEW`, 3 client khác nhau (client_a/b/c) để thử session isolation | `trace_output.log` (log lần chạy) | Có |
| `test_session_proxy.py` | 7 ca kiểm thử qua TCP socket thật (cổng 8401–8403): RYW, monotonic reads, session vector, write-set apply, không ghi đè mù | `test_output.log` (log lần chạy test) | Có |
| `proxy.py`, `replica.py` | Mỗi replica khởi tạo `store = {}` rỗng lúc bị khởi động; dữ liệu chỉ đến từ lệnh ghi của demo/test | — | Có |
| `trace_output.log`, `test_output.log` | — | Log lần chạy demo & test thật | Có |
