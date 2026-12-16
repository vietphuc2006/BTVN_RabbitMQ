"""Chương trình 1: Đăng ký môn (Producer).

Gửi thông báo đăng ký môn qua RabbitMQ (fanout exchange, durable, persistent)
và lưu lịch sử để có thể gửi lại thông báo cũ với cùng mã thông báo.
"""

import argparse
import json
import os
import uuid
from typing import Any, Dict, List
import pika

from rabbitmq_config import EXCHANGE_NAME, get_connection, setup_topology

HISTORY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "lich_su_thong_bao.json")


def load_history(history_file: str = HISTORY_FILE) -> List[Dict[str, Any]]:
    """Đọc danh sách thông báo đã gửi từ file JSON."""
    if not os.path.exists(history_file):
        return []
    with open(history_file, "r", encoding="utf-8") as f:
        return json.load(f)


def save_history(history: List[Dict[str, Any]], history_file: str = HISTORY_FILE) -> None:
    """Lưu danh sách thông báo đã gửi vào file JSON."""
    with open(history_file, "w", encoding="utf-8") as f:
        json.dump(history, f, ensure_ascii=False, indent=2)


def build_notification(
    ma_sinh_vien: str,
    ma_mon: str,
    so_tin_chi: int,
    ma_thong_bao: str | None = None,
) -> Dict[str, Any]:
    """Tạo payload thông báo gồm đủ 4 trường theo yêu cầu."""
    return {
        "ma_thong_bao": ma_thong_bao or f"TB-{uuid.uuid4().hex[:8].upper()}",
        "ma_sinh_vien": ma_sinh_vien.strip(),
        "ma_mon": ma_mon.strip(),
        "so_tin_chi": int(so_tin_chi),
    }


def publish_notification(notification: Dict[str, Any]) -> None:
    """Gửi thông báo persistent lên fanout exchange của RabbitMQ."""
    connection = get_connection()
    try:
        channel = connection.channel()
        setup_topology(channel)

        body = json.dumps(notification, ensure_ascii=False).encode("utf-8")
        channel.basic_publish(
            exchange=EXCHANGE_NAME,
            routing_key="",
            body=body,
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,  # Message persistent (delivery_mode=2)
                content_type="application/json",
            ),
        )
    finally:
        if connection.is_open:
            connection.close()


def send_new_notification(
    ma_sinh_vien: str,
    ma_mon: str,
    so_tin_chi: int,
    ma_thong_bao: str | None = None,
    history_file: str = HISTORY_FILE,
) -> Dict[str, Any]:
    """Tạo mới, gửi lên RabbitMQ và lưu vào lịch sử."""
    notification = build_notification(ma_sinh_vien, ma_mon, so_tin_chi, ma_thong_bao)
    publish_notification(notification)

    history = load_history(history_file)
    history.append(notification)
    save_history(history, history_file)

    print(f"[Đăng ký] Đã gửi thông báo mới: {notification}")
    return notification


def resend_notification(ma_thong_bao: str, history_file: str = HISTORY_FILE) -> Dict[str, Any] | None:
    """Tìm thông báo cũ theo mã và gửi lại lên RabbitMQ."""
    history = load_history(history_file)
    for item in history:
        if item["ma_thong_bao"].upper() == ma_thong_bao.strip().upper():
            publish_notification(item)
            print(f"[Đăng ký] Đã gửi lại thông báo cũ: {item}")
            return item

    print(f"[Đăng ký] Không tìm thấy thông báo có mã '{ma_thong_bao}'.")
    return None


def interactive_menu() -> None:
    """Menu tương tác trên terminal để gửi mới hoặc gửi lại thông báo cũ."""
    while True:
        print("\n=== CHƯƠNG TRÌNH ĐĂNG KÝ MÔN ===")
        print("1. Gửi thông báo đăng ký môn mới")
        print("2. Xem lịch sử & gửi lại thông báo cũ")
        print("0. Thoát")
        choice = input("Chọn chức năng: ").strip()

        if choice == "1":
            ma_sv = input("Nhập mã sinh viên: ").strip()
            ma_mon = input("Nhập mã môn: ").strip()
            tin_chi_raw = input("Nhập số tín chỉ: ").strip()
            if not ma_sv or not ma_mon or not tin_chi_raw.isdigit() or int(tin_chi_raw) <= 0:
                print("Dữ liệu không hợp lệ. Vui lòng nhập lại.")
                continue
            send_new_notification(ma_sv, ma_mon, int(tin_chi_raw))

        elif choice == "2":
            history = load_history()
            if not history:
                print("Chưa có thông báo nào trong lịch sử.")
                continue

            print("\n--- Danh sách thông báo đã gửi ---")
            for idx, item in enumerate(history, start=1):
                print(
                    f"{idx}. [{item['ma_thong_bao']}] "
                    f"SV: {item['ma_sinh_vien']} | Môn: {item['ma_mon']} | "
                    f"Tín chỉ: {item['so_tin_chi']}"
                )

            sel = input("Nhập STT hoặc mã thông báo muốn gửi lại (Enter để hủy): ").strip()
            if not sel:
                continue
            if sel.isdigit() and 1 <= int(sel) <= len(history):
                target_id = history[int(sel) - 1]["ma_thong_bao"]
            else:
                target_id = sel
            resend_notification(target_id)

        elif choice == "0":
            print("Đã thoát chương trình Đăng ký.")
            break
        else:
            print("Lựa chọn không hợp lệ.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Chương trình Đăng ký môn (Producer).")
    parser.add_argument("--sv", help="Mã sinh viên")
    parser.add_argument("--mon", help="Mã môn")
    parser.add_argument("--tin-chi", type=int, help="Số tín chỉ")
    parser.add_argument("--ma-tb", help="Mã thông báo tùy chọn (mặc định tự sinh)")
    parser.add_argument("--resend", help="Mã thông báo cũ cần gửi lại")
    args = parser.parse_args()

    if args.resend:
        resend_notification(args.resend)
    elif args.sv and args.mon and args.tin_chi:
        send_new_notification(args.sv, args.mon, args.tin_chi, args.ma_tb)
    else:
        interactive_menu()


if __name__ == "__main__":
    main()
