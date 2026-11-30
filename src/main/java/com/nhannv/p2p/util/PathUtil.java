package com.nhannv.p2p.util;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Set;

/**
 * Tiện ích chuẩn hóa và bảo vệ đường dẫn tệp (Milestone 6 Security & Path Sanitization).
 * Chống tấn công Directory Traversal ({@code ../}), chặn các ký tự cấm của hệ điều hành Windows,
 * và xử lý các tên thiết bị dành riêng (CON, PRN, AUX, NUL, COM1-9, LPT1-9).
 */
public final class PathUtil {

    private static final Set<String> WINDOWS_RESERVED_NAMES = Set.of(
            "CON", "PRN", "AUX", "NUL",
            "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
            "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9"
    );

    private static final Set<String> DANGEROUS_EXTENSIONS = Set.of(
            "exe", "bat", "cmd", "ps1", "vbs", "js", "msi", "jar", "scr", "com"
    );

    private PathUtil() {
    }

    /**
     * [S6 Fix]: Kiểm tra tệp có phần mở rộng thực thi hoặc kịch bản nguy hiểm.
     */
    public static boolean isPotentiallyDangerousFile(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            return false;
        }
        int dot = fileName.lastIndexOf('.');
        if (dot < 0 || dot == fileName.length() - 1) {
            return false;
        }
        String ext = fileName.substring(dot + 1).toLowerCase(Locale.ROOT).trim();
        return DANGEROUS_EXTENSIONS.contains(ext);
    }

    /**
     * Chuẩn hóa tên tệp nhận từ Peer để loại bỏ các ký tự độc hại, đường dẫn tương đối,
     * ký tự cấm của Windows, và tên thiết bị hệ thống.
     *
     * @param rawFileName tên tệp thô từ gói tin mạng
     * @return tên tệp an toàn tuyệt đối trên Windows/Linux/macOS
     */
    public static String sanitizeFileName(String rawFileName) {
        if (rawFileName == null || rawFileName.isBlank()) {
            return "downloaded_file";
        }

        // 1. Chỉ lấy phần tên tệp (bỏ toàn bộ thư mục cha / hoặc \)
        String clean = rawFileName.replace('\\', '/');
        int lastSlash = clean.lastIndexOf('/');
        if (lastSlash >= 0) {
            clean = clean.substring(lastSlash + 1);
        }

        // 2. Thay thế các ký tự cấm trên Windows: \ / : * ? " < > | cùng các ký tự điều khiển ASCII
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < clean.length(); i++) {
            char c = clean.charAt(i);
            if (c < 32 || c == ':' || c == '*' || c == '?' || c == '"' || c == '<' || c == '>' || c == '|' || c == '/' || c == '\\') {
                sb.append('_');
            } else {
                sb.append(c);
            }
        }
        clean = sb.toString().trim();

        // 3. Xóa các dấu chấm và khoảng trắng ở cuối tên tệp (Windows không cho phép)
        while (clean.endsWith(".") || clean.endsWith(" ")) {
            clean = clean.substring(0, clean.length() - 1).trim();
        }

        if (clean.isEmpty()) {
            return "downloaded_file";
        }

        // 4. Kiểm tra tên thiết bị dành riêng của Windows (ví dụ: con.txt, nul, com1.pdf)
        int dotIdx = clean.indexOf('.');
        String baseName = (dotIdx > 0) ? clean.substring(0, dotIdx) : clean;
        if (WINDOWS_RESERVED_NAMES.contains(baseName.toUpperCase(Locale.ROOT))) {
            clean = "p2p_" + clean;
        }

        // 5. Kiểm tra tính hợp lệ qua Path.of(...) để bắt InvalidPathException nếu có ký tự lạ
        try {
            Path.of(clean);
        } catch (InvalidPathException e) {
            clean = "safe_file_" + System.currentTimeMillis();
        }

        return clean;
    }

    /**
     * Tìm tệp đích không bị ghi đè ngẫu nhiên trong thư mục tải về.
     * Tránh Race Condition bằng cách tạo trước tệp hoặc kiểm tra an toàn.
     */
    public static File resolveSafeOutputFile(Path directory, String safeFileName) {
        String sanitized = sanitizeFileName(safeFileName);
        Path candidate = directory.resolve(sanitized);
        if (!Files.exists(candidate)) {
            return candidate.toFile();
        }

        int dotIndex = sanitized.lastIndexOf('.');
        String baseName = (dotIndex > 0) ? sanitized.substring(0, dotIndex) : sanitized;
        String extension = (dotIndex > 0) ? sanitized.substring(dotIndex) : "";

        int counter = 1;
        while (Files.exists(candidate)) {
            candidate = directory.resolve(baseName + " (" + counter + ")" + extension);
            counter++;
        }
        return candidate.toFile();
    }
}
