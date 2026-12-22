package com.nhannv.p2p.util;

import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import java.nio.charset.StandardCharsets;

/**
 * Lưu bí mật cục bộ (ví dụ khóa API Gemini) bằng <b>AES-256-GCM thật sự</b>, thay cho Base64.
 *
 * <p>Khóa mã hóa là 32 byte ngẫu nhiên, được tạo một lần và lưu ở thư mục home của người dùng
 * ({@code ~/.p2p-file-sharing/local-secret.key}, quyền 600 trên Linux/macOS) - <b>nằm ngoài thư mục dự án</b>,
 * nên sao chép/nộp/đẩy Git thư mục dự án không kéo theo khóa. Mô hình đe dọa: chống đọc lỏm file cấu hình
 * hoặc vô tình làm lộ nó; <b>không</b> chống được kẻ đã chiếm tài khoản người dùng trên cùng máy.</p>
 *
 * <p>Định dạng lưu: {@code enc:v1:<base64(iv|ciphertext|tag)>}. Giá trị cũ (Base64 trần) vẫn đọc được để
 * di trú, xem {@link #isLegacyFormat(String)}.</p>
 */
public final class LocalSecretStore {

    private static final String PREFIX = "enc:v1:";
    private static final int KEY_BYTES = 32;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final Path keyFile;
    private byte[] cachedKey;

    public LocalSecretStore() {
        this(defaultKeyFile());
    }

    public LocalSecretStore(Path keyFile) {
        this.keyFile = keyFile;
    }

    public static Path defaultKeyFile() {
        return Path.of(System.getProperty("user.home", "."), ".p2p-file-sharing", "local-secret.key");
    }

    public static boolean isProtectedFormat(String stored) {
        return stored != null && stored.startsWith(PREFIX);
    }

    /** Giá trị không có tiền tố {@code enc:v1:} là định dạng Base64 cũ (không an toàn) cần được lưu lại ở dạng mới. */
    public static boolean isLegacyFormat(String stored) {
        return stored != null && !stored.isBlank() && !isProtectedFormat(stored);
    }

    public synchronized String protect(String plain) throws GeneralSecurityException, IOException {
        SecretKeySpec key = new SecretKeySpec(loadOrCreateKey(), "AES");
        return PREFIX + CryptoUtil.encryptTextWithKey(plain == null ? "" : plain, key);
    }

    public synchronized String reveal(String stored) throws GeneralSecurityException, IOException {
        if (stored == null || stored.isBlank()) {
            return "";
        }
        if (isProtectedFormat(stored)) {
            SecretKeySpec key = new SecretKeySpec(loadOrCreateKey(), "AES");
            return CryptoUtil.decryptTextWithKey(stored.substring(PREFIX.length()), key);
        }
        // Định dạng cũ: Base64 trần (chỉ để di trú)
        return new String(Base64.getDecoder().decode(stored.trim()), StandardCharsets.UTF_8);
    }

    private byte[] loadOrCreateKey() throws IOException {
        if (cachedKey != null) {
            return cachedKey;
        }
        if (Files.exists(keyFile)) {
            byte[] existing = Files.readAllBytes(keyFile);
            if (existing.length != KEY_BYTES) {
                throw new IOException("File khóa cục bộ bị hỏng: " + keyFile);
            }
            cachedKey = existing;
            return cachedKey;
        }
        Path parent = keyFile.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        byte[] fresh = new byte[KEY_BYTES];
        RANDOM.nextBytes(fresh);
        try {
            Files.write(keyFile, fresh, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            restrictPermissions(keyFile);
            cachedKey = fresh;
        } catch (FileAlreadyExistsException race) {
            cachedKey = Files.readAllBytes(keyFile);
        }
        return cachedKey;
    }

    private static void restrictPermissions(Path file) {
        try {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException | IOException ignored) {
            // Windows (không hỗ trợ POSIX): dựa vào ACL mặc định của thư mục home người dùng
        }
    }
}
