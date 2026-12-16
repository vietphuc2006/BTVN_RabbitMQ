"""Chương trình 4: Thời khóa biểu (Consumer).

Nhận thông báo đăng ký môn, thêm môn vào thời khóa biểu của sinh viên và in danh sách môn.
"""

import argparse
from typing import Any, Dict, List

from rabbitmq_config import THOI_KHOA_BIEU_QUEUE, add_common_consumer_args, start_consumer


class ThoiKhoaBieuManager:
    """Quản lý danh sách môn đã đăng ký theo từng sinh viên."""

    def __init__(self) -> None:
        self.schedules: Dict[str, List[Dict[str, Any]]] = {}

    def process(self, data: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Thêm môn vào thời khóa biểu của sinh viên và in danh sách môn."""
        ma_sv = data["ma_sinh_vien"]
        mon_moi = {
            "ma_mon": data["ma_mon"],
            "so_tin_chi": int(data["so_tin_chi"]),
            "ma_thong_bao": data["ma_thong_bao"],
        }

        ds_mon = self.schedules.setdefault(ma_sv, [])
        ds_mon.append(mon_moi)

        ds_text = ", ".join(f"{m['ma_mon']} ({m['so_tin_chi']} TC)" for m in ds_mon)
        print(
            f"[Thời khóa biểu] Đã thêm môn {mon_moi['ma_mon']} cho SV {ma_sv} "
            f"[Mã TB: {mon_moi['ma_thong_bao']}]"
        )
        print(f"[Thời khóa biểu] Danh sách môn của SV {ma_sv}: {ds_text}")
        return ds_mon


def main() -> None:
    parser = argparse.ArgumentParser(description="Chương trình Thời khóa biểu (Consumer).")
    add_common_consumer_args(parser)
    args = parser.parse_args()

    manager = ThoiKhoaBieuManager()
    start_consumer(
        queue_name=THOI_KHOA_BIEU_QUEUE,
        service_name="Thời khóa biểu",
        handler=manager.process,
        deduplicate=not args.no_dedup,
        delay=args.delay,
    )


if __name__ == "__main__":
    main()
