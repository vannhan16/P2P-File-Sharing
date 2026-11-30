package com.nhannv.p2p.util;

import com.nhannv.p2p.model.TransferHistoryItem;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.function.Consumer;

/**
 * Tiện ích dùng chung cho các tác vụ truyền tải mạng: tính tốc độ, ghi nhận lịch sử và đo lường.
 */
public final class TransferUtil {

    private static final DateTimeFormatter HISTORY_TIME_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private TransferUtil() {
    }

    /**
     * Tính tốc độ truyền tải thời gian thực (MB/s).
     *
     * @param bytesTransferred tổng số byte đã truyền được trong phiên
     * @param startTimeNano    thời điểm bắt đầu tính bằng {@link System#nanoTime()}
     * @return tốc độ tính bằng Megabytes/giây (MB/s)
     */
    public static double calculateSpeedMBps(long bytesTransferred, long startTimeNano) {
        double elapsedSeconds = (System.nanoTime() - startTimeNano) / 1_000_000_000.0;
        if (elapsedSeconds <= 0.0001 || bytesTransferred <= 0) {
            return 0.0;
        }
        return (bytesTransferred / (1024.0 * 1024.0)) / elapsedSeconds;
    }

    /**
     * Ghi nhận một bản ghi lịch sử truyền tải vào callback chung.
     */
    public static void recordHistory(
            Consumer<TransferHistoryItem> historyCallback,
            String fileName,
            long sizeBytes,
            String peerEndpoint,
            String direction,
            double avgSpeedMBps,
            long durationMs,
            String shaStatus
    ) {
        if (historyCallback != null) {
            historyCallback.accept(new TransferHistoryItem(
                    LocalDateTime.now().format(HISTORY_TIME_FMT),
                    fileName,
                    sizeBytes,
                    peerEndpoint,
                    direction,
                    avgSpeedMBps,
                    durationMs,
                    shaStatus
            ));
        }
    }
}
