"""
run_demo.py - Lab Client-Centric Session Proxy
3 Replica servers run as REAL TCP socket servers (ports 8401, 8402, 8403);
the Session Proxy talks to them through socket RPC (WRITE/READ/GET_CLOCK/
FETCH_WRITES/APPLY_WRITES).
"""

import sys
import io

# Đảm bảo in tiếng Việt có dấu chuẩn trên terminal Windows
if sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

from replica import ReplicaServer
from proxy import SessionProxy

REPLICA_PORTS = {1: 8401, 2: 8402, 3: 8403}


def print_separator(title=""):
    print("\n" + "=" * 75)
    if title:
        print(f"  {title}")
        print("=" * 75, flush=True)


def main():
    print_separator("LAB CLIENT-CENTRIC SESSION PROXY (LECTURE 06 & 07)")
    print("Mô hình: 1 Session Proxy đứng giữa Client và 3 Server Replica qua TCP SOCKET")
    print(f"Replica TCP servers: S1=127.0.0.1:{REPLICA_PORTS[1]}, "
          f"S2=127.0.0.1:{REPLICA_PORTS[2]}, S3=127.0.0.1:{REPLICA_PORTS[3]}")
    print("Kiểm soát các ràng buộc nhất quán: Read-Your-Writes & Monotonic Reads\n", flush=True)

    # 1. Khởi tạo 3 Replica Servers THẬT trên TCP socket
    s1 = ReplicaServer(replica_id=1, port=REPLICA_PORTS[1])
    s2 = ReplicaServer(replica_id=2, port=REPLICA_PORTS[2])
    s3 = ReplicaServer(replica_id=3, port=REPLICA_PORTS[3])
    replicas = {1: s1, 2: s2, 3: s3}
    print("[SYSTEM] 3 Replica socket servers started and listening\n", flush=True)

    # 2. Khởi tạo Session Proxy (gọi RPC qua socket tới các replica)
    proxy = SessionProxy(replicas=replicas)

    try:
        # =====================================================================
        # KỊCH BẢN 1: BẢO TOÀN ĐẢM BẢO READ-YOUR-WRITES
        # =====================================================================
        print_separator("KỊCH BẢN 1: Kiểm thử Đảm bảo Read-Your-Writes")
        client_a = "Client_Alice"
        proxy.client_write(client_id=client_a, write_id="W1", key="Profile Name", val="Alice",
                           target_replica_id=1)
        proxy.client_read(client_id=client_a, read_id="R1", key="Profile Name",
                          target_replica_id=2, check_mode="READ_YOUR_WRITES")

        # =====================================================================
        # KỊCH BẢN 2: BẢO TOÀN ĐẢM BẢO MONOTONIC READS
        # =====================================================================
        print_separator("KỊCH BẢN 2: Kiểm thử Đảm bảo Monotonic Reads")
        print("Client thực hiện đọc dữ liệu mới ở S2, sau đó chuyển vùng sang Server S3 cũ (Stale S3).")
        print("Proxy ngăn chặn đọc lùi phiên bản và đồng bộ trước khi cho đọc.")
        proxy.client_write(client_id=client_a, write_id="W2", key="Status", val="Busy",
                           target_replica_id=2)
        proxy.client_read(client_id=client_a, read_id="R2", key="Status",
                          target_replica_id=2, check_mode="MONOTONIC_READS")
        proxy.client_read(client_id=client_a, read_id="R3", key="Status",
                          target_replica_id=3, check_mode="MONOTONIC_READS")

        # =====================================================================
        # KỊCH BẢN 3: ĐỘC LẬP PHIÊN GIỮA NHIỀU CLIENT (SESSION ISOLATION)
        # =====================================================================
        print_separator("KỊCH BẢN 3: Độc lập Phiên làm việc giữa các Client (Session Isolation)")
        client_b = "Client_Bob"
        print(f"Khởi tạo phiên mới cho {client_b}. Vector ban đầu: V_write=(0,0,0), V_read=(0,0,0)")
        proxy.client_write(client_id=client_b, write_id="W3", key="Balance", val="$500",
                           target_replica_id=3)
        proxy.client_read(client_id=client_b, read_id="R4", key="Balance",
                          target_replica_id=3, check_mode="READ_YOUR_WRITES")

        # =====================================================================
        # KỊCH BẢN 4: HAI WRITE ĐỒNG THỜI TỪ 2 REPLICA -> S3 KHÔNG ĐƯỢC GHI ĐÈ MÙ
        # =====================================================================
        print_separator("KỊCH BẢN 4: Ghi đồng thời ở S2 và S1, đọc tại S3 (chống ghi đè mù)")
        print("Client ghi k='OLD' vào S2 trước, rồi ghi k='NEW' vào S1 (hai nhánh đồng thời).")
        print("S3 trống; proxy kéo cả hai write. Bản ghi NEW (seq sau) phải thắng, không phụ thuộc thứ tự quét.")
        client_c = "Client_Charlie"
        proxy.client_write(client_id=client_c, write_id="W4_old", key="shared_key", val="OLD",
                           target_replica_id=2)
        proxy.client_write(client_id=client_c, write_id="W5_new", key="shared_key", val="NEW",
                           target_replica_id=1)
        res = proxy.client_read(client_id=client_c, read_id="R5", key="shared_key",
                                target_replica_id=3, check_mode="READ_YOUR_WRITES")
        assert res["val"] == "NEW", f"S3 phải trả 'NEW', nhận {res['val']!r}"
        print("[SYSTEM] Kiểm chứng: S3 trả 'NEW' đúng như write mới nhất của client.")

        print_separator("KẾT LUẬN THỰC NGHIỆM")
        print(" 100% các kịch bản kiểm thử thành công.")
        print(" Client-Centric Session Proxy đã kiểm soát chính xác Session Vectors,")
        print(" tự động phát hiện Stale Replica và khôi phục Write Set hoàn toàn trong suốt đối với Client.")
        print(" Write-Set được hợp nhất theo vector clock (không ghi đè mù) và proxy kiểm tra lại clock sau recovery.")
        print(" Toàn bộ giao tiếp Proxy <-> Replica đi qua TCP socket thật (ports 8401-8403).", flush=True)
    finally:
        s1.stop()
        s2.stop()
        s3.stop()


if __name__ == "__main__":
    main()
