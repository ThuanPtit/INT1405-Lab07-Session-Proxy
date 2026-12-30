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

| Thành phần | Công nghệ |
|---|---|
| Ngôn ngữ | Python 3 (đã kiểm thử Python 3.11.16) |
| Thư viện | Chỉ thư viện chuẩn: `socket`, `threading`, `json`, `unittest` |
| Giao tiếp | TCP `127.0.0.1:8401` (S1), `8402` (S2), `8403` (S3) — JSON RPC theo kết nối |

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

| Triệu chứng | Cách xử lý |
|---|---|
| `OSError: [WinError 10048] ... 8401` | Cổng bận (lần chạy trước chưa tắt) — đóng tiến trình python cũ hoặc chờ vài giây rồi chạy lại |
| `ModuleNotFoundError: replica` | Chưa `cd` vào `lab7_session_proxy` |
| Lỗi in tiếng Việt trên PowerShell | `chcp 65001` |
| Demo in ra thiếu dòng `Guarantee Preserved` | Lỗi thật (ConsistencyError) — xem log dòng `Recovery failed` phía trên |

## 11. Kết quả thực thi và ảnh chụp màn hình

Trích log thật (`run_demo.py`):

```text
===========================================================================
  KỊCH BẢN 1: Kiểm thử Đảm bảo Read-Your-Writes
===========================================================================
[CLIENT] Write W1 (Profile Name = 'Alice') -> Sent to Server S1
[S1] Write ACK | Client V_write updated to (1, 0, 0)
[SYSTEM] Routing Client Read R1 to Server S2... S2 Clock = (0,0,0)
[PROXY] Validation Failed! S2 Clock (0,0,0) < Client V_write (1,0,0)
[PROXY] Fetching missing Write Set W1 from S1 -> Applying to S2...
[S2] State Updated to (1,0,0) | Read R1 Executed -> Returns 'Alice'
[CLIENT] Read-Your-Writes Guarantee Preserved!
```

Kết quả test thật ngày 30/12/2026: `Ran 7 tests in 0.001s — OK`; `run_demo.py` exit 0.

### Ảnh chụp màn hình

> **Chưa có ảnh thực tế trong repo.** Cần tự chụp rồi lưu vào `screenshots/`; sau đó thay ghi chú bằng `![mô tả](screenshots/tên-ảnh.png)`.

| Tệp cần chụp | Nội dung bắt buộc phải thấy |
|---|---|
| `screenshots/session-consistency.png` | Terminal chạy `python run_demo.py`: thấy `KỊCH BẢN 1` với dòng `Validation Failed!`, `Fetching missing Write Set W1`, `Read R1 ... 'Alice'` và `Read-Your-Writes Guarantee Preserved!` |
| `screenshots/monotonic-reads.png` | `KỊCH BẢN 2` (đọc lùi từ S3 được kéo kịp) và `KỊCH BẢN 4` (ghi đồng thời S2/S1, đọc S3 trả bản mới) |
| `screenshots/unit-test.png` | Kết quả `python test_session_proxy.py` → `Ran 7 tests ... OK` |

## 12. Sản phẩm cần nộp

| Tệp | Vai trò |
|---|---|
| `replica.py` | `ReplicaServer`: TCP socket server, vector clock, `store`, `write_history`, `fetch_writes_since`, `apply_write_set` (so clock, không ghi đè mù) |
| `proxy.py` | `SessionProxy`, `ClientSession`: V_read/V_write, `client_write`, `client_read`, `_recover_stale_replica`, re-verify sau khôi phục |
| `run_demo.py` | Demo 4 kịch bản (RYW, Monotonic Reads, Session Isolation, ghi đồng thời) trên TCP 8401–8403 |
| `test_session_proxy.py` | 7 unit tests |
| `trace_output.log`, `test_output.log` | Minh chứng lần chạy |
| `DESIGN_REPORT.md` | Báo cáo thiết kế |
| `run_demo.bat` | Chạy nhanh trên Windows |
| `screenshots/` | Ảnh minh chứng (cần bổ sung) |

## 13. Tiêu chí đánh giá

| Tiêu chí | Trọng số | Bằng chứng |
|---|---:|---|
| Session Vector Tracking & Validation Logic | 40% | `ClientSession` (V_read, V_write), `is_clock_ge`, log `Validation Failed/Passed`, test 01/04 |
| Monotonic Reads & Read-Your-Writes Enforcement | 30% | `client_read` 2 chế độ, kịch bản 1–2–4 trong demo, test 02/03/05/07 |
| Stale Replica Write-Set Fetching & Recovery | 20% | `_recover_stale_replica`, `FETCH_WRITES`/`APPLY_WRITES`, log `Fetching missing Write Set`, test 06 |
| Documentation & Design Report | 10% | `DESIGN_REPORT.md` + README này |

## 14. Ghi chú về tính khớp giữa đề và bài làm

- Đề gợi ý Python, Java hoặc Go — bài làm **Python 3** thuần, socket TCP thật.
- Đã kiểm thử: `python run_demo.py` exit 0, `python test_session_proxy.py` 7/7 OK ngày 30/12/2026.
