package com.nhannv.p2p.network;

import com.nhannv.p2p.model.SharedFile;
import com.nhannv.p2p.model.TransferHistoryItem;
import com.nhannv.p2p.util.AppThreadPool;
import com.nhannv.p2p.util.PathUtil;
import javafx.concurrent.Task;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.DoubleConsumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Trình điều phối tải tệp trung tâm (Download Manager) nâng cấp cho Milestone 6:
 * Hỗ trợ kết nối {@code host:port} (Ngrok/Playit), truyền mã PIN bảo mật theo Challenge-Response,
 * trực quan hóa <b>Bản đồ 32 mảnh tải (BitTorrent Chunk Matrix)</b>,
 * phân loại trạng thái kết thúc {@link DownloadResult} và chống tải chồng (B4).
 */
public class DownloadManager {

    /** Số ô hiển thị trên Bản đồ mảnh tải (BitTorrent Chunk Matrix UI). */
    public static final int MATRIX_CHUNK_COUNT = 32;

    public static final int CHUNK_STATE_WAITING = 0;
    public static final int CHUNK_STATE_ACTIVE_PRIMARY = 1;
    public static final int CHUNK_STATE_ACTIVE_SWARM = 2;
    public static final int CHUNK_STATE_COMPLETED = 3;
    public static final int CHUNK_STATE_PAUSED_OR_RETRY = 4;

    @FunctionalInterface
    public interface ChunkMatrixCallback {
        void onChunkUpdate(int chunkIndex, int state);
    }

    private final Consumer<String> eventLogger;
    private DoubleConsumer speedSampleCallback;
    private Consumer<TransferHistoryItem> historyCallback;
    private ChunkMatrixCallback chunkMatrixCallback;
    private Supplier<String> authPinSupplier = () -> "";
    /** Nếu được đặt: tra PIN theo từng endpoint (mỗi peer một PIN riêng). */
    private volatile Function<String, String> authPinResolver;

    private SharedFile lastRequestedFile;
    private List<String> lastTargetEndpoints;
    private File lastCustomDestinationFile;

    private ResumableDownloadTask activeResumableTask;
    private SwarmDownloadTask activeSwarmTask;

    public DownloadManager(Consumer<String> eventLogger) {
        this.eventLogger = eventLogger;
    }

    public void setSpeedSampleCallback(DoubleConsumer speedSampleCallback) {
        this.speedSampleCallback = speedSampleCallback;
    }

    public void setHistoryCallback(Consumer<TransferHistoryItem> historyCallback) {
        this.historyCallback = historyCallback;
    }

    public void setChunkMatrixCallback(ChunkMatrixCallback chunkMatrixCallback) {
        this.chunkMatrixCallback = chunkMatrixCallback;
    }

    public void setAuthPinResolver(Function<String, String> resolver) {
        this.authPinResolver = resolver;
    }

    public synchronized List<String> getLastTargetEndpoints() {
        return lastTargetEndpoints == null ? List.of() : List.copyOf(lastTargetEndpoints);
    }

    private String resolvePinFor(String endpoint) {
        Function<String, String> resolver = authPinResolver;
        String pin = (resolver != null) ? resolver.apply(endpoint) : authPinSupplier.get();
        return pin == null ? "" : pin;
    }

    public void setAuthPinSupplier(Supplier<String> authPinSupplier) {
        if (authPinSupplier != null) {
            this.authPinSupplier = authPinSupplier;
        }
    }

    /**
     * [B4 Fix]: Khởi động phiên tải mới. Kiểm tra chặn tải chồng nếu đang có tác vụ chạy.
     */
    public synchronized Task<DownloadResult> startDownload(SharedFile sharedFile) {
        return startDownload(sharedFile, null);
    }

    /**
     * Khởi động phiên tải mới với vị trí lưu tệp tùy chọn do người dùng chỉ định.
     */
    public synchronized Task<DownloadResult> startDownload(SharedFile sharedFile, File customDestinationFile) {
        Objects.requireNonNull(sharedFile, "sharedFile");

        if (isDownloading()) {
            if (eventLogger != null) {
                eventLogger.accept("CẢNH BÁO: Đang có tác vụ tải khác đang chạy. Vui lòng tạm dừng hoặc đợi tải xong!");
            }
            return null;
        }

        if (lastRequestedFile == null || !lastRequestedFile.sha256Hash().equals(sharedFile.sha256Hash())) {
            resetAllChunks(CHUNK_STATE_WAITING);
        }

        this.lastRequestedFile = sharedFile;
        this.lastTargetEndpoints = sharedFile.resolvedTargetIps();
        this.lastCustomDestinationFile = customDestinationFile;

        return launchTaskInternal();
    }

    public synchronized boolean pauseCurrentDownload() {
        if (activeResumableTask != null && activeResumableTask.isRunning()) {
            activeResumableTask.pauseDownload();
            return true;
        }
        if (activeSwarmTask != null && activeSwarmTask.isRunning()) {
            activeSwarmTask.pauseDownload();
            return true;
        }
        return false;
    }

    public synchronized Task<DownloadResult> resumeCurrentDownload() {
        if (lastRequestedFile == null || lastTargetEndpoints == null || lastTargetEndpoints.isEmpty()) {
            return null;
        }
        if (isDownloading()) {
            return null;
        }
        return launchTaskInternal();
    }

    public synchronized void cancelCurrentDownload() {
        if (activeResumableTask != null) {
            Path partPath = activeResumableTask.getPartFilePath();
            Path metaPath = activeResumableTask.getPartMetaFilePath();
            activeResumableTask.cancelAndDeletePart();
            activeResumableTask = null;
            deleteFileQuietly(partPath);
            deleteFileQuietly(metaPath);
        }
        if (activeSwarmTask != null) {
            Path partPath = activeSwarmTask.getPartFilePath();
            Path metaPath = activeSwarmTask.getPartMetaFilePath();
            activeSwarmTask.cancelAndDeletePart();
            activeSwarmTask = null;
            deleteFileQuietly(partPath);
            deleteFileQuietly(metaPath);
        }
        if (lastRequestedFile != null) {
            String safeName = PathUtil.sanitizeFileName(lastRequestedFile.fileName());
            Path fallbackPart = Path.of(P2PServer.DOWNLOADS_DIR_NAME, safeName + ".part").toAbsolutePath();
            Path fallbackMeta = Path.of(P2PServer.DOWNLOADS_DIR_NAME, safeName + ".part.meta").toAbsolutePath();
            deleteFileQuietly(fallbackPart);
            deleteFileQuietly(fallbackMeta);
            if (eventLogger != null) {
                eventLogger.accept("Đã hủy tác vụ tải \"" + safeName + "\" và dọn dẹp file .part, .part.meta.");
            }
        }
        resetAllChunks(CHUNK_STATE_WAITING);
    }

    public synchronized boolean isDownloading() {
        return isTaskActive(activeResumableTask) || isTaskActive(activeSwarmTask);
    }

    private static boolean isTaskActive(Task<?> task) {
        if (task == null) {
            return false;
        }
        javafx.concurrent.Worker.State state = task.getState();
        return state == javafx.concurrent.Worker.State.READY
                || state == javafx.concurrent.Worker.State.SCHEDULED
                || state == javafx.concurrent.Worker.State.RUNNING;
    }

    public synchronized boolean canResume() {
        if (isDownloading() || lastRequestedFile == null) {
            return false;
        }
        String safeName = PathUtil.sanitizeFileName(lastRequestedFile.fileName());
        Path partPath = Path.of(P2PServer.DOWNLOADS_DIR_NAME, safeName + ".part").toAbsolutePath();
        return Files.exists(partPath);
    }

    private void resetAllChunks(int state) {
        if (chunkMatrixCallback != null) {
            for (int i = 0; i < MATRIX_CHUNK_COUNT; i++) {
                chunkMatrixCallback.onChunkUpdate(i, state);
            }
        }
    }

    private Task<DownloadResult> launchTaskInternal() {
        String currentPin = lastTargetEndpoints.isEmpty() ? authPinSupplier.get() : resolvePinFor(lastTargetEndpoints.get(0));
        if (lastTargetEndpoints.size() > 1) {
            activeResumableTask = null;
            activeSwarmTask = new SwarmDownloadTask(
                    lastRequestedFile,
                    lastTargetEndpoints,
                    currentPin,
                    lastCustomDestinationFile,
                    eventLogger,
                    speedSampleCallback,
                    historyCallback,
                    chunkMatrixCallback
            );
            activeSwarmTask.setPinResolver(this::resolvePinFor);
            AppThreadPool.execute(activeSwarmTask);
            return activeSwarmTask;
        } else {
            activeSwarmTask = null;
            String targetEndpoint = lastTargetEndpoints.get(0);
            activeResumableTask = new ResumableDownloadTask(
                    lastRequestedFile,
                    targetEndpoint,
                    currentPin,
                    lastCustomDestinationFile,
                    eventLogger,
                    speedSampleCallback,
                    historyCallback,
                    chunkMatrixCallback
            );
            AppThreadPool.execute(activeResumableTask);
            return activeResumableTask;
        }
    }

    private static void deleteFileQuietly(Path path) {
        if (path != null) {
            try {
                Files.deleteIfExists(path);
            } catch (IOException ignored) {
            }
        }
    }
}
