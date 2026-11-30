package com.nhannv.p2p.network;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Objects;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Quản lý tệp siêu dữ liệu phân đoạn tải về (<b>Sidecar Metadata: {@code <fileName>.part.meta}</b>).
 * <p>
 * Thống nhất kiến trúc tệp {@code .part} giữa tác vụ đơn nguồn ({@link ResumableDownloadTask})
 * và đa nguồn Swarm ({@link SwarmDownloadTask}):
 * <ul>
 *   <li>Chia tệp thành các khối chuẩn (mặc định 1 MB mỗi khối).</li>
 *   <li>Lưu trữ trạng thái các khối đã hoàn thành vào tệp {@code .part.meta} theo cấu trúc key=value dễ đọc.</li>
 *   <li>Cho phép tiếp tục tải (Resume) bền vững ngay cả khi tắt mở lại ứng dụng.</li>
 * </ul>
 */
public final class DownloadPartMeta {

    private static final Logger LOG = Logger.getLogger(DownloadPartMeta.class.getName());

    /** Kích thước khối mặc định cho phân đoạn tải tệp = 1 MB. */
    public static final int DEFAULT_BLOCK_SIZE = 1024 * 1024;

    private final Path metaFilePath;
    private final String sha256;
    private final long totalSize;
    private final int blockSize;
    private final int totalBlocks;
    private final BitSet completedBlocks;

    public DownloadPartMeta(Path metaFilePath, String sha256, long totalSize, int blockSize) {
        this.metaFilePath = Objects.requireNonNull(metaFilePath, "metaFilePath");
        this.sha256 = (sha256 == null) ? "" : sha256.trim();
        this.totalSize = Math.max(0L, totalSize);
        this.blockSize = Math.max(1024, blockSize);
        this.totalBlocks = (int) Math.max(1, (this.totalSize + this.blockSize - 1) / this.blockSize);
        this.completedBlocks = new BitSet(this.totalBlocks);
    }

    public Path getMetaFilePath() {
        return metaFilePath;
    }

    public String getSha256() {
        return sha256;
    }

    public long getTotalSize() {
        return totalSize;
    }

    public int getBlockSize() {
        return blockSize;
    }

    public int getTotalBlocks() {
        return totalBlocks;
    }

    public synchronized boolean isBlockCompleted(int blockIndex) {
        if (blockIndex < 0 || blockIndex >= totalBlocks) {
            return false;
        }
        return completedBlocks.get(blockIndex);
    }

    public synchronized void markBlockCompleted(int blockIndex) {
        if (blockIndex >= 0 && blockIndex < totalBlocks) {
            completedBlocks.set(blockIndex);
        }
    }

    public synchronized boolean isAllCompleted() {
        if (totalSize == 0) {
            return true;
        }
        return completedBlocks.nextClearBit(0) >= totalBlocks;
    }

    public synchronized List<Integer> getIncompleteBlocks() {
        List<Integer> list = new ArrayList<>();
        for (int i = 0; i < totalBlocks; i++) {
            if (!completedBlocks.get(i)) {
                list.add(i);
            }
        }
        return list;
    }

    public synchronized long getDownloadedBytes() {
        long bytes = 0L;
        for (int i = 0; i < totalBlocks; i++) {
            if (completedBlocks.get(i)) {
                long currentBlockLength = (i == totalBlocks - 1)
                        ? (totalSize - ((long) i * blockSize))
                        : blockSize;
                bytes += Math.max(0L, currentBlockLength);
            }
        }
        return Math.min(bytes, totalSize);
    }

    /**
     * Nạp metadata từ đĩa nếu tệp {@code .part.meta} đã tồn tại và khớp SHA-256 + totalSize,
     * hoặc tạo mới nếu chưa tồn tại hoặc tệp nguồn đã thay đổi.
     */
    public static DownloadPartMeta loadOrCreate(Path metaFilePath, String expectedSha, long expectedSize) {
        return loadOrCreate(metaFilePath, expectedSha, expectedSize, DEFAULT_BLOCK_SIZE);
    }

    public static DownloadPartMeta loadOrCreate(Path metaFilePath, String expectedSha, long expectedSize, int blockSize) {
        if (Files.exists(metaFilePath)) {
            try (BufferedReader reader = Files.newBufferedReader(metaFilePath, StandardCharsets.UTF_8)) {
                String shaLine = "";
                long sizeLine = -1L;
                int blkSizeLine = blockSize;
                String blocksLine = "";

                String line;
                while ((line = reader.readLine()) != null) {
                    int eq = line.indexOf('=');
                    if (eq > 0) {
                        String key = line.substring(0, eq).trim();
                        String val = line.substring(eq + 1).trim();
                        switch (key) {
                            case "sha256" -> shaLine = val;
                            case "totalSize" -> sizeLine = Long.parseLong(val);
                            case "blockSize" -> blkSizeLine = Integer.parseInt(val);
                            case "completed" -> blocksLine = val;
                        }
                    }
                }

                // Nếu metadata cũ khớp kích thước và hash với kỳ vọng, nạp lại tiến độ
                if (sizeLine == expectedSize && (expectedSha.isBlank() || shaLine.equalsIgnoreCase(expectedSha))) {
                    DownloadPartMeta meta = new DownloadPartMeta(metaFilePath, shaLine, sizeLine, blkSizeLine);
                    if (!blocksLine.isEmpty()) {
                        for (String part : blocksLine.split(",")) {
                            String trimmed = part.trim();
                            if (!trimmed.isEmpty()) {
                                int idx = Integer.parseInt(trimmed);
                                meta.markBlockCompleted(idx);
                            }
                        }
                    }
                    return meta;
                } else {
                    LOG.info("Metadata cũ không khớp thông tin nguồn (File đã thay đổi) -> tạo mới");
                    Files.deleteIfExists(metaFilePath);
                }
            } catch (Exception e) {
                LOG.log(Level.FINE, "Không thể đọc tệp sidecar .part.meta, tạo lại từ đầu: " + metaFilePath, e);
            }
        }

        DownloadPartMeta newMeta = new DownloadPartMeta(metaFilePath, expectedSha, expectedSize, blockSize);
        newMeta.save();
        return newMeta;
    }

    /**
     * Ghi trạng thái xuống tệp đĩa an toàn bằng tệp tạm và Atomic Move.
     */
    public synchronized void save() {
        Path tempPath = metaFilePath.resolveSibling(metaFilePath.getFileName().toString() + ".tmp");
        try {
            if (metaFilePath.getParent() != null) {
                Files.createDirectories(metaFilePath.getParent());
            }
            try (BufferedWriter writer = Files.newBufferedWriter(tempPath, StandardCharsets.UTF_8)) {
                writer.write("sha256=" + sha256 + "\n");
                writer.write("totalSize=" + totalSize + "\n");
                writer.write("blockSize=" + blockSize + "\n");
                writer.write("totalBlocks=" + totalBlocks + "\n");

                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < totalBlocks; i++) {
                    if (completedBlocks.get(i)) {
                        if (!sb.isEmpty()) {
                            sb.append(",");
                        }
                        sb.append(i);
                    }
                }
                writer.write("completed=" + sb + "\n");
            }
            Files.move(tempPath, metaFilePath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            LOG.log(Level.FINE, "Lỗi ghi sidecar .part.meta: " + metaFilePath, e);
        }
    }

    public void delete() {
        try {
            Files.deleteIfExists(metaFilePath);
        } catch (IOException ignored) {
        }
    }
}
