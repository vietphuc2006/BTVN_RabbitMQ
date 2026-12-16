"""Chương trình 3: Học phí (Consumer).

Nhận thông báo đăng ký môn, cộng dồn (số tín chỉ * đơn giá tự chọn) và in tổng tiền.
"""

import argparse
from typing import Any, Dict

from rabbitmq_config import HOC_PHI_QUEUE, add_common_consumer_args, start_consumer

DEFAULT_DON_GIA = 500_000


class HocPhiTracker:
    """Theo dõi tổng số tín chỉ và tổng học phí theo từng sinh viên."""

    def __init__(self, don_gia: int) -> None:
        if don_gia <= 0:
            raise ValueError("Đơn giá phải lớn hơn 0.")
        self.don_gia = don_gia
        self.tong_tin_chi: Dict[str, int] = {}
        self.tong_tien: Dict[str, int] = {}

    def process(self, data: Dict[str, Any]) -> int:
        """Cộng số tín chỉ * đơn giá vào tổng tiền của sinh viên và in kết quả."""
        ma_sv = data["ma_sinh_vien"]
        ma_mon = data["ma_mon"]
        tin_chi = int(data["so_tin_chi"])
        ma_tb = data["ma_thong_bao"]

        tien_mon = tin_chi * self.don_gia
        self.tong_tin_chi[ma_sv] = self.tong_tin_chi.get(ma_sv, 0) + tin_chi
        self.tong_tien[ma_sv] = self.tong_tien.get(ma_sv, 0) + tien_mon

        print(
            f"[Học phí] SV {ma_sv} | Môn {ma_mon}: "
            f"{tin_chi} × {self.don_gia:,} = {tien_mon:,} VNĐ "
            f"-> Tổng tiền: {self.tong_tien[ma_sv]:,} VNĐ "
            f"({self.tong_tin_chi[ma_sv]} tín chỉ) [Mã TB: {ma_tb}]"
        )
        return self.tong_tien[ma_sv]


def prompt_don_gia() -> int:
    """Hỏi người dùng nhập đơn giá một tín chỉ khi khởi động."""
    raw = input(f"Nhập đơn giá mỗi tín chỉ (VNĐ, mặc định {DEFAULT_DON_GIA:,}): ").strip()
    if not raw:
        return DEFAULT_DON_GIA
    clean = raw.replace(",", "").replace(".", "")
    if not clean.isdigit() or int(clean) <= 0:
        print(f"Đơn giá không hợp lệ, dùng mặc định {DEFAULT_DON_GIA:,} VNĐ.")
        return DEFAULT_DON_GIA
    return int(clean)


def main() -> None:
    parser = argparse.ArgumentParser(description="Chương trình Học phí (Consumer).")
    parser.add_argument(
        "--don-gia",
        type=int,
        help=f"Đơn giá mỗi tín chỉ (VNĐ). Nếu bỏ trống sẽ hỏi khi chạy (mặc định {DEFAULT_DON_GIA:,}).",
    )
    add_common_consumer_args(parser)
    args = parser.parse_args()

    don_gia = args.don_gia if args.don_gia is not None else prompt_don_gia()
    tracker = HocPhiTracker(don_gia=don_gia)
    print(f"[Học phí] Đơn giá áp dụng: {don_gia:,} VNĐ/tín chỉ.")

    start_consumer(
        queue_name=HOC_PHI_QUEUE,
        service_name="Học phí",
        handler=tracker.process,
        deduplicate=not args.no_dedup,
        delay=args.delay,
    )


if __name__ == "__main__":
    main()
