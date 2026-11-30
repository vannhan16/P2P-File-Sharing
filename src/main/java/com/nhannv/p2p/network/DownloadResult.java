package com.nhannv.p2p.network;

/**
 * Kết quả phân loại trạng thái kết thúc của một tác vụ tải tệp (Milestone 6).
 * Giúp giao diện và các luồng phân biệt rõ ràng giữa "Tạm dừng" (PAUSED) và "Lỗi" (FAILED).
 */
public enum DownloadResult {
    /** Tải thành công 100% và mã băm SHA-256 hoàn toàn khớp. */
    COMPLETED,

    /** Người dùng hoặc hệ thống chủ động tạm dừng phiên tải (bảo toàn tệp .part và .part.meta). */
    PAUSED,

    /** Người dùng chủ động bấm Hủy tác vụ và xóa tệp tạm .part. */
    CANCELLED,

    /** Thất bại do sai mã PIN bảo mật (AUTH_FAILED / -401) hoặc bị khóa do nhập sai nhiều lần. */
    AUTH_FAILED,

    /** Thất bại do lỗi mạng, gián đoạn socket, hoặc sai lệch mã SHA-256. */
    FAILED
}
