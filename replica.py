"""
replica.py - Replica Server cho Lab Client-Centric Session Proxy
Quản lý trạng thái Key-Value cục bộ, Vector Clock (c1, c2, c3), và nhật ký Write-Set.
Hỗ trợ chạy độc lập qua TCP Socket hoặc gọi trực tiếp trong tiến trình.

Quy tắc hợp nhất khi áp dụng Write-Set (apply_write_set):
  - Không ghi đè mù. Với từng key, so clock của bản ghi mới với bản ghi đang có:
      1. clock mới trội hơn (lớn hơn hoặc bằng mọi thành phần, hơn ít nhất 1) -> thay.
      2. clock cũ trội hơn -> giữ bản cũ.
      3. hai clock ĐỒNG THỜI -> tie-break theo (seq, timestamp, origin_replica, write_id)
         để mọi replica chọn cùng một bản ghi thắng, không phụ thuộc thứ tự nhận.
Nhờ vậy kết quả áp dụng Write-Set là như nhau dù quét replica theo thứ tự nào.
"""

import socket
import threading
import json
import time


def clock_dominates(a, b):
    """True nếu vector clock a trội hơn b (a >= b mọi thành phần và hơn ít nhất 1)."""
    return all(x >= y for x, y in zip(a, b)) and any(x > y for x, y in zip(a, b))


def write_rank(record):
    """Khóa tie-break cố định cho các write đồng thời (dùng seq của proxy nếu có)."""
    return (
        record.get("seq", 0),
        record.get("timestamp", 0.0),
        record.get("origin_replica", 0),
        record.get("write_id", ""),
    )


def should_replace(existing, candidate):
    """True nếu bản ghi `candidate` nên thay thế `existing` cho cùng một key."""
    if existing is None:
        return True
    old_c = existing["clock"]
    new_c = candidate["clock"]
    if clock_dominates(new_c, old_c):
        return True
    if clock_dominates(old_c, new_c):
        return False
    # Cùng clock hoặc đồng thời: chọn theo khóa tie-break cố định.
    return write_rank(candidate) > write_rank(existing)


class ReplicaServer:
    def __init__(self, replica_id: int, host: str = "127.0.0.1", port: int = None):
        self.replica_id = replica_id  # 1, 2, hoặc 3
        self.host = host
        self.port = port

        # Vector Clock [c1, c2, c3] biểu diễn các write mà replica này đã áp dụng
        self.vector_clock = [0, 0, 0]

        # Kho dữ liệu cục bộ: key -> {"val": val, "clock": [...], "write_id": write_id}
        self.store = {}

        # Nhật ký các phép ghi đã thực thi (Write History Log) để phục vụ đồng bộ cho replica khác
        self.write_history = []

        self.lock = threading.Lock()
        self.running = False
        self.server_socket = None
        self.thread = None

        if self.port is not None:
            self.start_socket_server()

    def start_socket_server(self):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(10)
        self.running = True
        self.thread = threading.Thread(target=self._listen_loop, daemon=True)
        self.thread.start()

    def _listen_loop(self):
        while self.running:
            try:
                conn, _ = self.server_socket.accept()
                threading.Thread(target=self._handle_client, args=(conn,), daemon=True).start()
            except Exception:
                break

    def _handle_client(self, conn):
        try:
            raw = conn.recv(8192).decode("utf-8")
            if not raw:
                return
            req = json.loads(raw)
            op = req.get("op")

            if op == "WRITE":
                resp = self.execute_write(req["write_id"], req["key"], req["val"],
                                          req.get("client_vector"), req.get("seq", 0))
            elif op == "READ":
                resp = self.execute_read(req["key"])
            elif op == "GET_CLOCK":
                resp = self.get_clock()
            elif op == "FETCH_WRITES":
                resp = self.fetch_writes_since(req.get("since_clock", [0, 0, 0]))
            elif op == "APPLY_WRITES":
                resp = self.apply_write_set(req.get("writes", []))
            else:
                resp = {"status": "ERROR", "msg": f"Unknown op {op}"}

            conn.sendall(json.dumps(resp).encode("utf-8"))
        finally:
            conn.close()

    def execute_write(self, write_id: str, key: str, val: str, client_vector: list = None,
                      seq: int = 0) -> dict:
        """Thực thi ghi dữ liệu tại replica: tăng clock của chính nó và ghi nhận vào lịch sử."""
        with self.lock:
            # Tăng phần tử của replica mình trong vector clock
            self.vector_clock[self.replica_id - 1] += 1
            clock_snapshot = list(self.vector_clock)

            record = {
                "write_id": write_id,
                "key": key,
                "val": val,
                "clock": clock_snapshot,
                "origin_replica": self.replica_id,
                "seq": seq,
                "timestamp": time.time()
            }
            if should_replace(self.store.get(key), record):
                self.store[key] = record
            self.write_history.append(record)

            return {
                "status": "ACK",
                "replica_id": self.replica_id,
                "write_id": write_id,
                "clock": clock_snapshot
            }

    def execute_read(self, key: str) -> dict:
        """Đọc dữ liệu hiện tại kèm vector clock của replica."""
        with self.lock:
            record = self.store.get(key)
            val = record["val"] if record else None
            return {
                "status": "OK",
                "replica_id": self.replica_id,
                "key": key,
                "val": val,
                "write_id": record["write_id"] if record else None,
                "clock": list(self.vector_clock)
            }

    def get_clock(self) -> dict:
        with self.lock:
            return {"status": "OK", "replica_id": self.replica_id, "clock": list(self.vector_clock)}

    def fetch_writes_since(self, since_clock: list) -> dict:
        """Lấy danh sách các write mà replica này có nhưng since_clock chưa bao quát."""
        with self.lock:
            missing_writes = []
            for item in self.write_history:
                item_clock = item["clock"]
                # Nếu write này chưa được since_clock bao quát
                origin_idx = item["origin_replica"] - 1
                if item_clock[origin_idx] > since_clock[origin_idx]:
                    missing_writes.append(item)
            return {
                "status": "OK",
                "replica_id": self.replica_id,
                "writes": missing_writes
            }

    def apply_write_set(self, writes: list) -> dict:
        """Áp dụng Write-Set thiếu từ replica khác để đồng bộ và cập nhật clock.

        Không ghi đè mù: với từng key, chỉ thay bản ghi hiện có khi write mới
        trội hơn theo vector clock, hoặc thắng tie-break cố định khi đồng thời.
        """
        with self.lock:
            applied = []
            # Sắp theo clock tăng dần để log/kết quả ổn định, không phụ thuộc thứ tự nhận.
            ordered = sorted(writes, key=lambda w: (tuple(w["clock"]),
                                                     w.get("seq", 0),
                                                     w.get("timestamp", 0.0),
                                                     w.get("write_id", "")))
            for w in ordered:
                key = w["key"]
                candidate = {
                    "write_id": w["write_id"],
                    "val": w["val"],
                    "clock": list(w["clock"]),
                    "origin_replica": w["origin_replica"],
                    "seq": w.get("seq", 0),
                    "timestamp": w.get("timestamp", time.time())
                }
                if should_replace(self.store.get(key), candidate):
                    self.store[key] = candidate
                    applied.append(w["write_id"])
                # Thêm vào history nếu chưa có
                if not any(item["write_id"] == w["write_id"] for item in self.write_history):
                    self.write_history.append(w)

                # Hợp nhất Vector Clock: clock = max(local_clock, write_clock)
                for i in range(3):
                    self.vector_clock[i] = max(self.vector_clock[i], w["clock"][i])

            return {
                "status": "OK",
                "replica_id": self.replica_id,
                "clock": list(self.vector_clock),
                "applied": applied
            }

    def stop(self):
        self.running = False
        if self.server_socket:
            try:
                self.server_socket.close()
            except Exception:
                pass
