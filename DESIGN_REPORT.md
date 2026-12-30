# Báo cáo thiết kế — Lab 06 & 07: Client-Centric Session Proxy

## 1. Mục tiêu
Xây dựng middleware **Session Proxy** giữa client và 3 replica (`S1, S2, S3`) để
bảo toàn hai đảm bảo nhất quán hướng client mà không cần đồng bộ toàn cục:
- **Read-Your-Writes (RYW)**: sau khi client ghi, mọi lần đọc sau đó của chính
  client đó phải thấy bản ghi của mình.
- **Monotonic Reads (MR)**: client không bao giờ đọc phải phiên bản cũ hơn lần đọc
  trước đó của chính nó.
Khi replica đích bị trễ (stale), proxy tự động kéo **Write-Set** còn thiếu từ
replica khác và áp dụng trước khi trả kết quả.

## 2. Kiến trúc
```
Client ──▶ SessionProxy ──TCP socket RPC──▶ S1 :8401 / S2 :8402 / S3 :8403
             │  sessions[client_id] = { V_read, V_write }
             │  validate Clock(S_k) >= V_required
             └─ stale recovery: FETCH_WRITES + APPLY_WRITES
```
- `replica.py`: `ReplicaServer` chạy **TCP socket server thật** khi có `port`;
  giữ `vector_clock[c1,c2,c3]`, `store`, `write_history`; phục vụ các op
  `WRITE`, `READ`, `GET_CLOCK`, `FETCH_WRITES`, `APPLY_WRITES`.
- `proxy.py`: `SessionProxy` gửi RPC qua socket tới replica (nếu replica không có
  port — dùng cho unit test thuần — thì gọi method trực tiếp).
- `run_demo.py`: khởi động 3 replica socket server (8401–8403) và chạy 3 kịch bản.
- `test_session_proxy.py`: 4 unit test cho session vector, RYW, MR, cô lập phiên.

## 3. Vector Clock & Session Vectors
- Mỗi replica `S_k` giữ vector `(c1, c2, c3)`; khi `S_k` nhận ghi mới, `c_k += 1`.
- Mỗi client có:
  - `V_write`: hợp nhất (max từng thành phần) clock của các write client đã thực hiện.
  - `V_read`: hợp nhất clock của replica tại mỗi lần đọc của client.
- Quan hệ `clock_a >= clock_b` nghĩa là mọi thành phần `a[i] >= b[i]`.

## 4. Kiểm tra & phục hồi stale replica
Khi client đọc từ `S_k` với chế độ `READ_YOUR_WRITES` (cần `Clock(S_k) >= V_write`)
hoặc `MONOTONIC_READS` (cần `Clock(S_k) >= V_read`):
1. Proxy lấy clock hiện tại của `S_k` qua RPC `GET_CLOCK`.
2. Nếu điều kiện sai → phát hiện stale, duyệt các replica khác, gọi `FETCH_WRITES`
   với `since_clock = clock hiện tại của S_k`.
3. Với mỗi tập write thiếu, gọi `APPLY_WRITES` để `S_k` cập nhật `store` và
   hợp nhất vector clock (`max`), lặp tới khi đạt vector yêu cầu.
4. Proxy **kiểm tra lại** `Clock(S_k) >= vector yêu cầu` sau recovery. Nếu vẫn
   thiếu, proxy raise `ConsistencyError` (không tuyên bố guarantee được bảo toàn).
5. `S_k` thực hiện `READ`, trả kết quả; proxy kiểm tra clock tại lúc đọc thật sự
   đạt vector yêu cầu rồi mới in "Guarantee Preserved", sau đó cập nhật
   `V_read = max(V_read, clock)`.

### 4.1 Hợp nhất Write-Set không ghi đè mù
`apply_write_set` xét từng key, so clock của bản ghi mới với bản ghi đang có:
- clock mới trội hơn (`>=` mọi thành phần, `>` ít nhất 1) → thay;
- clock cũ trội hơn → giữ bản cũ;
- hai clock **đồng thời** → tie-break cố định theo `(seq, timestamp, origin_replica,
  write_id)`. `seq` do proxy cấp tăng dần cho mỗi `client_write`, nên write sau của
  cùng client thắng khi đồng thời. Thứ tự áp dụng được sắp theo clock tăng dần và
  kết quả không phụ thuộc thứ tự quét replica.

Trước khi sửa, `apply_write_set` ghi đè `store[key]` theo thứ tự quét replica:
client ghi `OLD` vào S2 rồi `NEW` vào S1, đọc tại S3, S3 trả `OLD` dù proxy vẫn in
"Read-Your-Writes Guarantee Preserved!". Test `test_05` và kịch bản 4 trong demo
kiểm chứng lỗi này đã được sửa.

## 5. Kịch bản demo (log trong `trace_output.log`)
1. **Read-Your-Writes**: Alice ghi W1 vào S1 (`V_write=(1,0,0)`); đọc R1 từ S2
   (`clock=(0,0,0)`) → proxy phát hiện stale, kéo W1 từ S1 sang S2 (qua socket),
   trả `'Alice'`.
2. **Monotonic Reads**: Alice ghi W2 vào S2, đọc từ S2; chuyển sang S3 stale
   (`clock=(0,0,0)`) → kéo W1, W2 từ S1/S2, S3 đạt `(1,1,0)`, trả `'Busy'`.
3. **Session Isolation**: Bob (phiên mới, vector 0) ghi/đọc trên S3 độc lập với Alice.
4. **Ghi đồng thời, chống ghi đè mù**: Charlie ghi `OLD` vào S2 rồi `NEW` vào S1;
   đọc tại S3 → proxy kéo cả hai write, S3 trả `NEW` (đúng write mới nhất).

## 6. Điểm mạnh & giới hạn
- Toàn bộ giao tiếp Proxy ↔ Replica trong demo là TCP socket thật; client không
  cần biết replica nào stale.
- Write-Set được lấy theo `since_clock` nên chỉ truyền các bản ghi còn thiếu.
- Hợp nhất Write-Set theo vector clock, không phụ thuộc thứ tự quét replica;
  proxy kiểm tra lại clock sau recovery và raise `ConsistencyError` nếu thất bại.
- Giới hạn: `fetch_writes_since` so theo thành phần gốc của từng write; đủ cho
  phạm vi mô phỏng 3 replica. Proxy giữ trạng thái session trong RAM, chưa bền
  vững qua restart. Tie-break cho write đồng thời là quy ước của proxy, không
  phải đồng hồ vật lý phân tán.
- Kiểm thử: `test_session_proxy.py` có 7 test, gồm probe ghi đồng thời (`test_05`)
  và kiểm tra kết quả không phụ thuộc thứ tự áp dụng (`test_06`).

## 7. Minh chứng
- Code: `proxy.py`, `replica.py`, `run_demo.py`, `test_session_proxy.py`.
- Log: `trace_output.log`; báo cáo: `DESIGN_REPORT.md` (file này) + `README.md`.
- Chạy lại: `python run_demo.py`, `python test_session_proxy.py`.
