"""Chương trình 2: Email (Consumer).

Nhận thông báo đăng ký môn từ RabbitMQ và in thông báo đã gửi email cho sinh viên.
"""

import argparse
from typing import Any, Dict

from rabbitmq_config import EMAIL_QUEUE, add_common_consumer_args, start_consumer


def handle_email(data: Dict[str, Any]) -> None:
    """Xử lý gửi email (in ra màn hình theo yêu cầu đề bài)."""
    print(
        f"Đã gửi email cho SV {data['ma_sinh_vien']} "
        f"về việc đăng ký môn {data['ma_mon']} "
        f"({data['so_tin_chi']} tín chỉ) [Mã TB: {data['ma_thong_bao']}]"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Chương trình Email (Consumer).")
    add_common_consumer_args(parser)
    args = parser.parse_args()

    start_consumer(
        queue_name=EMAIL_QUEUE,
        service_name="Email",
        handler=handle_email,
        deduplicate=not args.no_dedup,
        delay=args.delay,
    )


if __name__ == "__main__":
    main()
