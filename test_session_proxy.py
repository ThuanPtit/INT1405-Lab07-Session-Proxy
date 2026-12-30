"""
test_session_proxy.py - Bộ kiểm thử tự động (Unit Tests) cho Lab Client-Centric Session Proxy
Khẳng định tính đúng đắn toán học của Vector Clock và các đảm bảo tính nhất quán.
"""

import unittest
from replica import ReplicaServer, should_replace
from proxy import SessionProxy


class TestClientCentricSessionProxy(unittest.TestCase):
    def setUp(self):
        self.s1 = ReplicaServer(replica_id=1)
        self.s2 = ReplicaServer(replica_id=2)
        self.s3 = ReplicaServer(replica_id=3)
        self.replicas = {1: self.s1, 2: self.s2, 3: self.s3}
        self.proxy = SessionProxy(self.replicas)

    def test_01_session_vector_tracking(self):
        """Kiểm thử việc cập nhật V_write của Client sau mỗi thao tác Write."""
        session = self.proxy.get_session("User1")
        self.assertEqual(session.V_write, [0, 0, 0])
        self.assertEqual(session.V_read, [0, 0, 0])

        self.proxy.client_write("User1", "W1", "email", "user@test.com", target_replica_id=1)
        self.assertEqual(session.V_write, [1, 0, 0])
        self.assertEqual(self.s1.vector_clock, [1, 0, 0])
        self.assertEqual(self.s2.vector_clock, [0, 0, 0])

    def test_02_read_your_writes_with_stale_recovery(self):
        """Kiểm thử Read-Your-Writes khi đọc từ replica bị chậm (stale replica)."""
        session = self.proxy.get_session("Alice")

        # Alice ghi vào S1
        self.proxy.client_write("Alice", "W1", "Profile", "Alice_V1", target_replica_id=1)
        self.assertEqual(session.V_write, [1, 0, 0])

        # S2 đang stale (clock = [0, 0, 0])
        self.assertEqual(self.s2.vector_clock, [0, 0, 0])

        # Alice đọc từ S2 -> Proxy phải tự động sync và trả về 'Alice_V1'
        res = self.proxy.client_read("Alice", "R1", "Profile", target_replica_id=2, check_mode="READ_YOUR_WRITES")
        self.assertEqual(res["val"], "Alice_V1")
        self.assertEqual(self.s2.vector_clock, [1, 0, 0])
        self.assertEqual(session.V_read, [1, 0, 0])

    def test_03_monotonic_reads_preservation(self):
        """Kiểm thử đảm bảo Monotonic Reads: không bao giờ đọc phải trạng thái cũ hơn lần đọc trước."""
        session = self.proxy.get_session("Bob")

        # Ghi bản 1 lên S1
        self.proxy.client_write("Bob", "W1", "Counter", "10", target_replica_id=1)
        # Ghi bản 2 lên S1
        self.proxy.client_write("Bob", "W2", "Counter", "20", target_replica_id=1)

        # Bob đọc từ S1 -> nhận được 20, V_read = [2, 0, 0]
        res1 = self.proxy.client_read("Bob", "R1", "Counter", target_replica_id=1, check_mode="MONOTONIC_READS")
        self.assertEqual(res1["val"], "20")
        self.assertEqual(session.V_read, [2, 0, 0])

        # Bob chuyển sang đọc ở S3 (S3 ban đầu có clock = [0, 0, 0])
        self.assertEqual(self.s3.vector_clock, [0, 0, 0])
        res2 = self.proxy.client_read("Bob", "R2", "Counter", target_replica_id=3, check_mode="MONOTONIC_READS")

        # S3 phải được đồng bộ lên [2, 0, 0] và trả về 20, không bị thụt lùi
        self.assertEqual(res2["val"], "20")
        self.assertEqual(self.s3.vector_clock, [2, 0, 0])

    def test_04_session_isolation(self):
        """Kiểm thử tính cô lập phiên: hai client khác nhau duy trì hai session vector độc lập."""
        sess_c1 = self.proxy.get_session("C1")
        sess_c2 = self.proxy.get_session("C2")

        self.proxy.client_write("C1", "W_C1", "doc", "draft1", target_replica_id=1)
        self.assertEqual(sess_c1.V_write, [1, 0, 0])
        self.assertEqual(sess_c2.V_write, [0, 0, 0])  # C2 không bị ảnh hưởng

    def test_05_concurrent_writes_not_blindly_overwritten(self):
        """Probe: ghi OLD vào S2 trước, ghi NEW vào S1 sau, đọc ở S3 -> phải trả NEW.

        Trước khi sửa, apply_write_set ghi đè mù theo thứ tự quét replica nên S3
        trả 'OLD' dù vẫn in 'Read-Your-Writes Guarantee Preserved!'.
        """
        self.proxy.client_write("Charlie", "W_old", "k", "OLD", target_replica_id=2)
        self.proxy.client_write("Charlie", "W_new", "k", "NEW", target_replica_id=1)
        self.assertEqual(self.s1.vector_clock, [1, 0, 0])
        self.assertEqual(self.s2.vector_clock, [0, 1, 0])

        res = self.proxy.client_read("Charlie", "R1", "k", target_replica_id=3,
                                     check_mode="READ_YOUR_WRITES")
        self.assertEqual(res["val"], "NEW")
        self.assertEqual(self.s3.store["k"]["val"], "NEW")
        self.assertEqual(self.s3.vector_clock, [1, 1, 0])

    def test_06_apply_write_set_order_independent(self):
        """Áp Write-Set theo thứ tự nào cũng cho cùng kết quả (không phụ thuộc thứ tự quét)."""
        self.s1.execute_write("W_old", "k", "OLD", None, seq=1)
        self.s2.execute_write("W_new", "k", "NEW", None, seq=2)
        writes_old = list(self.s1.write_history)
        writes_new = list(self.s2.write_history)

        r3 = ReplicaServer(replica_id=3)
        r3.apply_write_set(writes_new + writes_old)   # thứ tự ngược
        self.assertEqual(r3.store["k"]["val"], "NEW")

        r3b = ReplicaServer(replica_id=3)
        r3b.apply_write_set(writes_old + writes_new)
        self.assertEqual(r3b.store["k"]["val"], "NEW")

    def test_07_causally_newer_write_always_wins(self):
        """Write có clock trội hơn luôn thắng, kể cả khi seq/timestamp nhỏ hơn."""
        newer = {"write_id": "W2", "key": "k", "val": "NEW", "clock": [2, 1, 0],
                 "origin_replica": 1, "seq": 1, "timestamp": 10.0}
        older = {"write_id": "W1", "key": "k", "val": "OLD", "clock": [1, 0, 0],
                 "origin_replica": 1, "seq": 99, "timestamp": 99.0}
        self.assertTrue(should_replace(older, newer))
        self.assertFalse(should_replace(newer, older))


if __name__ == "__main__":
    unittest.main()
