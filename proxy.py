"""
proxy.py - Client-Centric Session Proxy
Đóng vai trò Middleware thông minh đứng giữa Client và các Replica Server (S1, S2, S3).
Theo dõi Session Vectors (V_read, V_write), thẩm định tính nhất quán, tự động phát hiện
Stale Replica và kéo Write Set (Stale Replica Recovery) để bảo toàn:
1. Read-Your-Writes
2. Monotonic Reads

Sau khi khôi phục, proxy LUÔN kiểm tra lại clock của replica đích. Nếu vẫn chưa đạt
vector yêu cầu, proxy báo lỗi ConsistencyError thay vì in "Guarantee Preserved".
"""

import json
import socket
from typing import Dict, List, Optional
from replica import ReplicaServer


class ConsistencyError(Exception):
    """Không thể bảo toàn đảm bảo nhất quán cho client sau khi đã cố khôi phục."""


class ClientSession:
    def __init__(self, client_id: str):
        self.client_id = client_id
        # Vector phiên làm việc của client: [c_S1, c_S2, c_S3]
        self.V_read = [0, 0, 0]
        self.V_write = [0, 0, 0]


class SessionProxy:
    def __init__(self, replicas: Dict[int, ReplicaServer]):
        """
        replicas: Dict mapping replica_id (1, 2, 3) tới đối tượng ReplicaServer
        """
        self.replicas = replicas
        self.sessions: Dict[str, ClientSession] = {}
        self._write_seq = 0  # số thứ tự write toàn cục, dùng tie-break khi đồng thời

    def get_session(self, client_id: str) -> ClientSession:
        if client_id not in self.sessions:
            self.sessions[client_id] = ClientSession(client_id)
        return self.sessions[client_id]

    @staticmethod
    def format_vector(v: List[int], space: bool = True) -> str:
        if space:
            return f"({v[0]}, {v[1]}, {v[2]})"
        return f"({v[0]},{v[1]},{v[2]})"

    @staticmethod
    def is_clock_ge(clock_a: List[int], clock_b: List[int]) -> bool:
        """Kiểm tra clock_a >= clock_b (toàn bộ thành phần đều >=)"""
        return all(clock_a[i] >= clock_b[i] for i in range(len(clock_a)))

    # ------------------------------------------------------------------ #
    #  Replica transport: TCP socket when replica has a port, otherwise
    #  in-process call (kept for pure unit tests).
    # ------------------------------------------------------------------ #
    @staticmethod
    def _rpc(replica, op: str, **kwargs) -> dict:
        port = getattr(replica, "port", None)
        if port:
            host = getattr(replica, "host", "127.0.0.1")
            with socket.create_connection((host, port), timeout=4.0) as sock:
                sock.sendall(json.dumps({"op": op, **kwargs}).encode("utf-8"))
                data = b""
                while True:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    data += chunk
            return json.loads(data.decode("utf-8"))
        if op == "WRITE":
            return replica.execute_write(kwargs["write_id"], kwargs["key"], kwargs["val"],
                                         kwargs.get("client_vector"), kwargs.get("seq", 0))
        if op == "READ":
            return replica.execute_read(kwargs["key"])
        if op == "GET_CLOCK":
            return replica.get_clock()
        if op == "FETCH_WRITES":
            return replica.fetch_writes_since(kwargs.get("since_clock", [0, 0, 0]))
        if op == "APPLY_WRITES":
            return replica.apply_write_set(kwargs.get("writes", []))
        raise ValueError(f"Unknown op {op}")

    def client_write(self, client_id: str, write_id: str, key: str, val: str, target_replica_id: int) -> dict:
        """
        Client gửi yêu cầu ghi qua Proxy tới một replica chỉ định.
        Proxy cập nhật V_write của client dựa trên vector clock trả về từ replica.
        """
        session = self.get_session(client_id)
        replica = self.replicas[target_replica_id]
        self._write_seq += 1
        seq = self._write_seq

        # In log gửi Write
        print(f"[CLIENT] Write {write_id} ({key} = '{val}') -> Sent to Server S{target_replica_id}")

        # Thực thi ghi trên replica đích (qua TCP socket thật khi replica có port)
        res = self._rpc(replica, "WRITE", write_id=write_id, key=key, val=val,
                        client_vector=session.V_write, seq=seq)
        new_clock = res["clock"]

        # Cập nhật Vector V_write của Client
        for i in range(3):
            session.V_write[i] = max(session.V_write[i], new_clock[i])

        print(f"[S{target_replica_id}] Write ACK | Client V_write updated to {self.format_vector(session.V_write)}")
        return res

    def client_read(self, client_id: str, read_id: str, key: str, target_replica_id: int,
                    check_mode: str = "READ_YOUR_WRITES") -> dict:
        """
        Client gửi yêu cầu đọc qua Proxy tới replica chỉ định.
        Proxy kiểm tra:
        - Nếu check_mode == "READ_YOUR_WRITES": Replica Clock phải >= Client.V_write
        - Nếu check_mode == "MONOTONIC_READS": Replica Clock phải >= Client.V_read
        Nếu vi phạm: Proxy tự động kéo Write Set thiếu từ replica nguồn và cập nhật replica đích.
        Sau đó proxy kiểm tra LẠI clock; chỉ in "Guarantee Preserved" khi thật sự đạt.
        """
        session = self.get_session(client_id)
        target_replica = self.replicas[target_replica_id]

        # Lấy Clock hiện tại của Target Replica qua socket RPC
        target_clock_res = self._rpc(target_replica, "GET_CLOCK")
        target_clock = target_clock_res["clock"]

        print(f"[SYSTEM] Routing Client Read {read_id} to Server S{target_replica_id}... S{target_replica_id} Clock = {self.format_vector(target_clock, space=False)}")

        # Xác định vector cần kiểm tra tùy thuộc vào guarantee
        required_vector = session.V_write if check_mode == "READ_YOUR_WRITES" else session.V_read
        vector_name = "V_write" if check_mode == "READ_YOUR_WRITES" else "V_read"

        # Kiểm tra tính hợp lệ
        if not self.is_clock_ge(target_clock, required_vector):
            # Phát hiện Stale Replica!
            print(f"[PROXY] Validation Failed! S{target_replica_id} Clock {self.format_vector(target_clock, space=False)} < Client {vector_name} {self.format_vector(required_vector, space=False)}")

            # Khôi phục Stale Replica: Tìm kiếm và kéo Write Set còn thiếu từ các replica khác
            self._recover_stale_replica(target_replica_id, target_clock, required_vector)

            # Cập nhật lại Clock sau khi sync
            target_clock = self._rpc(target_replica, "GET_CLOCK")["clock"]

            # Kiểm tra LẠI sau recovery: không tuyên bố bảo toàn nếu vẫn stale.
            if not self.is_clock_ge(target_clock, required_vector):
                print(f"[PROXY] Recovery FAILED! S{target_replica_id} Clock {self.format_vector(target_clock, space=False)} still < Client {vector_name} {self.format_vector(required_vector, space=False)}")
                raise ConsistencyError(
                    f"S{target_replica_id} vẫn stale sau recovery: clock="
                    f"{target_clock}, cần {required_vector} ({vector_name})"
                )
            print(f"[PROXY] Recovery succeeded! S{target_replica_id} Clock = {self.format_vector(target_clock, space=False)} >= {vector_name} {self.format_vector(required_vector, space=False)}")

        read_res = self._rpc(target_replica, "READ", key=key)
        # Clock quan sát được tại thời điểm đọc (replica trả về kèm kết quả READ).
        observed_clock = read_res.get("clock", target_clock)
        if self.is_clock_ge(target_clock, required_vector):
            print(f"[S{target_replica_id}] Validation Passed! Read {read_id} Executed -> Returns '{read_res['val']}'")
        else:
            print(f"[S{target_replica_id}] Read {read_id} Executed -> Returns '{read_res['val']}'")

        # Cập nhật V_read của phiên client: V_read = max(V_read, clock quan sát được)
        for i in range(3):
            session.V_read[i] = max(session.V_read[i], observed_clock[i])

        # Chỉ xác nhận guarantee khi clock tại lúc đọc thật sự >= vector yêu cầu.
        if not self.is_clock_ge(observed_clock, required_vector):
            print(f"[CLIENT] {vector_name} NOT satisfied at read time: observed "
                  f"{self.format_vector(observed_clock, space=False)} < "
                  f"{self.format_vector(required_vector, space=False)}")
            raise ConsistencyError(
                f"Đọc {read_id} tại S{target_replica_id} không đạt {vector_name}: "
                f"clock quan sát {observed_clock} < {required_vector}"
            )

        if check_mode == "READ_YOUR_WRITES":
            print(f"[CLIENT] Read-Your-Writes Guarantee Preserved!")
        elif check_mode == "MONOTONIC_READS":
            print(f"[CLIENT] Monotonic Reads Guarantee Preserved!")

        return read_res

    def _recover_stale_replica(self, target_replica_id: int, current_clock: List[int], target_vector: List[int]):
        """
        Quét qua các replica khác để tìm các bản ghi Write-Set mà target_replica còn thiếu.
        Kéo (Fetch) về và áp dụng (Apply) vào target_replica.
        """
        target_replica = self.replicas[target_replica_id]

        for other_id, other_replica in self.replicas.items():
            if other_id == target_replica_id:
                continue

            # Kiểm tra xem replica khác có dữ liệu mới hơn không (qua socket)
            fetch_res = self._rpc(other_replica, "FETCH_WRITES", since_clock=current_clock)
            missing_writes = fetch_res.get("writes", [])

            if missing_writes:
                write_names = ", ".join(w["write_id"] for w in missing_writes)
                print(f"[PROXY] Fetching missing Write Set {write_names} from S{other_id} -> Applying to S{target_replica_id}...")
                self._rpc(target_replica, "APPLY_WRITES", writes=missing_writes)
                # Cập nhật lại current_clock sau khi apply
                current_clock = self._rpc(target_replica, "GET_CLOCK")["clock"]

                # Nếu đã thỏa mãn target_vector thì dừng
                if self.is_clock_ge(current_clock, target_vector):
                    break
