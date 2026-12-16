"""Chương trình 5 (Mở rộng): Thống kê sĩ số từng môn (Consumer)."""

import json
from typing import Dict, Set
from rabbitmq_config import EXCHANGE_NAME, get_connection

THONG_KE_QUEUE = "thong_ke_queue"
si_so_mon: Dict[str, Set[str]] = {}
processed_ids: Set[str] = set()


def on_message(ch, method, properties, body: bytes) -> None:
    data = json.loads(body.decode("utf-8"))
    ma_tb = data.get("ma_thong_bao", "")
    ma_sv = data["ma_sinh_vien"]
    ma_mon = data["ma_mon"]

    if ma_tb not in processed_ids:
        processed_ids.add(ma_tb)
        si_so_mon.setdefault(ma_mon, set()).add(ma_sv)
        print(f"[Thống kê] Nhận đăng ký: SV {ma_sv} -> Môn {ma_mon}")
        print("[Thống kê] Sĩ số hiện tại:", {m: len(svs) for m, svs in si_so_mon.items()})

    ch.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    connection = get_connection()
    channel = connection.channel()
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=THONG_KE_QUEUE, durable=True)
    channel.queue_bind(exchange=EXCHANGE_NAME, queue=THONG_KE_QUEUE)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=THONG_KE_QUEUE, on_message_callback=on_message, auto_ack=False)

    print(f"[Thống kê] Đang lắng nghe trên queue '{THONG_KE_QUEUE}'...")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()