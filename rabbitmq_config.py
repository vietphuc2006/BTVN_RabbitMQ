"""Cấu hình dùng chung, khởi tạo topology và consumer runner cho RabbitMQ."""

import argparse
import json
import os
import time
from typing import Callable, Dict, Any, Set
import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")

# Exchange kiểu fanout để broadcast thông báo đăng ký môn đến cả 3 service
EXCHANGE_NAME = "dang_ky_mon_exchange"

# 3 queue durable riêng biệt cho 3 consumer
EMAIL_QUEUE = "email_queue"
HOC_PHI_QUEUE = "hoc_phi_queue"
THOI_KHOA_BIEU_QUEUE = "thoi_khoa_bieu_queue"

ALL_QUEUES = (EMAIL_QUEUE, HOC_PHI_QUEUE, THOI_KHOA_BIEU_QUEUE)


def get_connection() -> pika.BlockingConnection:
    """Tạo kết nối BlockingConnection tới RabbitMQ."""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
    )
    return pika.BlockingConnection(parameters)


def setup_topology(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    """Khai báo exchange durable, các queue durable và binding tương ứng.

    Khai báo đầy đủ ở cả producer và consumer giúp đảm bảo queue luôn tồn tại
    và nhận được message ngay cả khi một consumer chưa khởi động.
    """
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type="fanout",
        durable=True,
    )

    for queue_name in ALL_QUEUES:
        channel.queue_declare(queue=queue_name, durable=True)
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)


def add_common_consumer_args(parser: argparse.ArgumentParser) -> None:
    """Thêm các tham số CLI dùng chung cho các consumer."""
    parser.add_argument(
        "--no-dedup",
        action="store_true",
        help="Tắt kiểm tra trùng mã thông báo (dùng để demo khi gửi lại thông báo cũ).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="Độ trễ (giây) trước khi gửi manual ack (dùng để test crash trước ack).",
    )


def make_message_callback(
    service_name: str,
    handler: Callable[[Dict[str, Any]], None],
    deduplicate: bool = True,
    delay: float = 0.0,
    processed_ids: Set[str] | None = None,
):
    """Tạo callback xử lý message có hỗ trợ kiểm tra trùng lặp và manual ack."""
    seen_ids = processed_ids if processed_ids is not None else set()

    def on_message(ch, method, properties, body: bytes) -> None:
        data = json.loads(body.decode("utf-8"))
        ma_thong_bao = data.get("ma_thong_bao", "")

        if delay > 0:
            print(f"[{service_name}] Đang xử lý {ma_thong_bao} (chờ {delay}s trước khi ack)...")
            time.sleep(delay)

        if deduplicate and ma_thong_bao in seen_ids:
            print(
                f"[{service_name}] Bỏ qua thông báo trùng mã '{ma_thong_bao}' "
                f"(SV: {data.get('ma_sinh_vien')}, Môn: {data.get('ma_mon')})."
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        handler(data)
        if ma_thong_bao:
            seen_ids.add(ma_thong_bao)

        # Manual ack: chỉ xác nhận đã xử lý xong sau khi handler hoàn tất
        ch.basic_ack(delivery_tag=method.delivery_tag)

    return on_message


def start_consumer(
    queue_name: str,
    service_name: str,
    handler: Callable[[Dict[str, Any]], None],
    deduplicate: bool = True,
    delay: float = 0.0,
) -> None:
    """Kết nối RabbitMQ và lắng nghe message từ queue với manual ack."""
    connection = get_connection()
    channel = connection.channel()
    setup_topology(channel)

    channel.basic_qos(prefetch_count=1)
    callback = make_message_callback(
        service_name=service_name,
        handler=handler,
        deduplicate=deduplicate,
        delay=delay,
    )
    channel.basic_consume(
        queue=queue_name,
        on_message_callback=callback,
        auto_ack=False,  # Ack thủ công (manual ack)
    )

    dedup_status = "BẬT" if deduplicate else "TẮT"
    print(f"[{service_name}] Đang lắng nghe trên queue '{queue_name}' (Chống trùng: {dedup_status})...")
    print(f"[{service_name}] Nhấn Ctrl+C để dừng.")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print(f"\n[{service_name}] Đang dừng...")
        channel.stop_consuming()
    finally:
        if connection.is_open:
            connection.close()
