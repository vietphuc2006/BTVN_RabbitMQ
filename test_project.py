"""Kiểm thử logic của 4 chương trình và cơ chế RabbitMQ (mock channel)."""

import json
import os
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import dang_ky
import email_service
import hoc_phi_service
import rabbitmq_config
import thoi_khoa_bieu_service


class TestDangKy(unittest.TestCase):
    def test_build_notification_has_required_fields(self) -> None:
        tb = dang_ky.build_notification("SV001", "KTPM", 3, ma_thong_bao="TB-TEST01")
        self.assertEqual(tb["ma_thong_bao"], "TB-TEST01")
        self.assertEqual(tb["ma_sinh_vien"], "SV001")
        self.assertEqual(tb["ma_mon"], "KTPM")
        self.assertEqual(tb["so_tin_chi"], 3)

    def test_send_and_resend_keeps_same_ma_thong_bao(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            hist_path = os.path.join(tmpdir, "history.json")
            with patch("dang_ky.publish_notification") as mock_pub:
                created = dang_ky.send_new_notification(
                    "SV001", "KTPM", 3, ma_thong_bao="TB-001", history_file=hist_path
                )
                resent = dang_ky.resend_notification("TB-001", history_file=hist_path)

            self.assertEqual(mock_pub.call_count, 2)
            self.assertEqual(created, resent)
            self.assertEqual(resent["ma_thong_bao"], "TB-001")


class TestConsumers(unittest.TestCase):
    def test_email_handler(self) -> None:
        with patch("builtins.print") as mock_print:
            email_service.handle_email(
                {
                    "ma_thong_bao": "TB-1",
                    "ma_sinh_vien": "SV001",
                    "ma_mon": "KTPM",
                    "so_tin_chi": 3,
                }
            )
        printed = mock_print.call_args[0][0]
        self.assertIn("Đã gửi email cho SV SV001", printed)

    def test_hoc_phi_tracker_accumulates_per_student(self) -> None:
        tracker = hoc_phi_service.HocPhiTracker(don_gia=500_000)
        total1 = tracker.process(
            {"ma_thong_bao": "TB-1", "ma_sinh_vien": "SV001", "ma_mon": "M1", "so_tin_chi": 3}
        )
        total2 = tracker.process(
            {"ma_thong_bao": "TB-2", "ma_sinh_vien": "SV001", "ma_mon": "M2", "so_tin_chi": 2}
        )
        self.assertEqual(total1, 1_500_000)
        self.assertEqual(total2, 2_500_000)

    def test_thoi_khoa_bieu_manager_adds_courses(self) -> None:
        manager = thoi_khoa_bieu_service.ThoiKhoaBieuManager()
        manager.process(
            {"ma_thong_bao": "TB-1", "ma_sinh_vien": "SV001", "ma_mon": "KTPM", "so_tin_chi": 3}
        )
        ds = manager.process(
            {"ma_thong_bao": "TB-2", "ma_sinh_vien": "SV001", "ma_mon": "CSDL", "so_tin_chi": 4}
        )
        self.assertEqual([m["ma_mon"] for m in ds], ["KTPM", "CSDL"])

    def test_manual_ack_and_deduplication(self) -> None:
        tracker = hoc_phi_service.HocPhiTracker(don_gia=500_000)
        callback = rabbitmq_config.make_message_callback(
            service_name="Học phí",
            handler=tracker.process,
            deduplicate=True,
        )
        ch = MagicMock()
        method = MagicMock(delivery_tag=99)
        body = json.dumps(
            {"ma_thong_bao": "TB-DUP", "ma_sinh_vien": "SV001", "ma_mon": "KTPM", "so_tin_chi": 3}
        ).encode("utf-8")

        # Gửi 2 lần cùng ma_thong_bao -> chỉ cộng tiền 1 lần, nhưng đều ack để xóa khỏi queue
        callback(ch, method, None, body)
        callback(ch, method, None, body)

        self.assertEqual(tracker.tong_tien["SV001"], 1_500_000)
        self.assertEqual(ch.basic_ack.call_count, 2)
        ch.basic_ack.assert_called_with(delivery_tag=99)


if __name__ == "__main__":
    unittest.main()
