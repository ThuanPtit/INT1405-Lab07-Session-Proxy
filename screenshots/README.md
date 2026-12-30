# Ảnh minh chứng — LAB 07

Thư mục này đang **trống** (chưa có ảnh thực tế). Chụp trên máy của bạn rồi lưu đúng tên dưới đây.

| Tệp | Cách chụp | Phải thấy gì |
|---|---|---|
| `session-consistency.png` | Chạy `python run_demo.py`; chụp KỊCH BẢN 1 | `[CLIENT] Write W1 ... -> Sent to Server S1`, `[PROXY] Validation Failed! S2 Clock (0,0,0) < Client V_write (1,0,0)`, `[PROXY] Fetching missing Write Set W1 from S1 -> Applying to S2...`, `[S2] State Updated to (1,0,0) \| Read R1 Executed -> Returns 'Alice'`, `[CLIENT] Read-Your-Writes Guarantee Preserved!` |
| `monotonic-reads.png` | Cùng lần chạy, chụp KỊCH BẢN 2 (và nên có KỊCH BẢN 4) | KỊCH BẢN 2: đọc S2 rồi chuyển S3 stale → kéo W1, W2 → `Returns 'Busy'`; KỊCH BẢN 4: ghi đồng thời S2/S1, đọc S3 → `Returns 'NEW'` |
| `unit-test.png` | Chạy `python test_session_proxy.py`; chụp cuối output | `Ran 7 tests in ...` và `OK` |

## Cách chụp nhanh trên Windows

1. `Win + Shift + S` → chọn vùng → lưu vào thư mục này với tên đúng bảng trên.
2. Nếu cổng 8401–8403 bận (lần chạy trước chưa tắt): đóng tiến trình python cũ rồi chạy lại.
3. Sau khi có ảnh: mở `../README.md`, mục 11, thay ghi chú bằng `![mô tả](screenshots/session-consistency.png)` v.v.

Không dùng ảnh từ Internet hoặc ảnh dựng lại từ kết quả không chạy.
