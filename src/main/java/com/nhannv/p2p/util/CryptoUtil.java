package com.nhannv.p2p.util;

import javax.crypto.Cipher;
import javax.crypto.KeyAgreement;
import javax.crypto.Mac;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.spec.KeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tiện ích bảo mật mạng P2P:
 * <ul>
 *   <li><b>Xác thực Challenge-Response HMAC-SHA256:</b> Mã PIN không bao giờ truyền dạng thô qua mạng.
 *       Server gửi Nonce ngẫu nhiên, Client tính HMAC-SHA256 với khóa dẫn xuất từ PIN để chứng minh sở hữu PIN.</li>
 *   <li><b>So sánh thời gian không đổi (Constant-time comparison):</b> Chống tấn công kênh bên (Timing Attacks)
 *       bằng {@link MessageDigest#isEqual(byte[], byte[])}.</li>
 *   <li><b>Mã hóa đối xứng AES-256-GCM:</b> Chỉ dùng để mã hóa <b>tin nhắn chat</b> (khóa phiên ECDH có gắn PIN)
 *       và các bí mật lưu cục bộ (xem {@link LocalSecretStore}). Bảo vệ tính bảo mật và toàn vẹn
 *       (128-bit Authentication Tag). <b>Luồng truyền tệp KHÔNG được mã hóa</b>: tệp đi qua TCP thuần và
 *       chỉ được kiểm tra toàn vẹn bằng SHA-256.</li>
 *   <li><b>Sinh ngẫu nhiên bảo mật (CSPRNG):</b> Dùng {@link SecureRandom} để sinh Nonce, IV và mã PIN 6 số.</li>
 * </ul>
 *
 * <p><b>Giới hạn đã biết của PIN 6 số:</b> giao thức Challenge-Response không phải là PAKE. Kẻ bắt được một cặp
 * (nonce, HMAC) trên mạng có thể dò PIN ngoại tuyến (offline) với tối đa 10^6 khả năng; cơ chế khóa IP chỉ chặn
 * được tấn công trực tuyến. Chi phí PBKDF2 ({@value #PBKDF2_ITERATIONS} vòng) chỉ làm chậm việc dò chứ không
 * ngăn được hoàn toàn. Chỉ nên dùng trong mạng LAN/VPN tin cậy.</p>
 */
public final class CryptoUtil {

    private static final String KEY_DERIVATION_ALGO = "PBKDF2WithHmacSHA256";
    private static final String HMAC_ALGO = "HmacSHA256";
    private static final String AES_GCM_TRANSFORMATION = "AES/GCM/NoPadding";
    private static final byte[] DEFAULT_SALT = "VKU-P2P-AES256-GCM-SALT-2026".getBytes(StandardCharsets.UTF_8);
    private static final byte[] HMAC_SALT = "VKU-P2P-HMAC-CHALLENGE-SALT-2026".getBytes(StandardCharsets.UTF_8);

    private static final int KEY_LENGTH_BITS = 256;
    private static final int PBKDF2_ITERATIONS = 120_000;
    private static final int MAX_KEY_CACHE_ENTRIES = 8;
    private static final int GCM_IV_LENGTH_BYTES = 12;
    private static final int GCM_TAG_LENGTH_BITS = 128;
    private static final int NONCE_LENGTH_BYTES = 16;

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    // PBKDF2 120k vòng khá tốn CPU; cache khóa đã dẫn xuất để không phải tính lại ở mỗi yêu cầu (vd. mỗi block Swarm).
    private static final Map<String, byte[]> HMAC_KEY_CACHE = new ConcurrentHashMap<>();
    private static final Map<String, SecretKeySpec> AES_KEY_CACHE = new ConcurrentHashMap<>();

    private CryptoUtil() {
    }

    /**
     * Sinh mã PIN bảo mật ngẫu nhiên 6 chữ số bằng CSPRNG {@link SecureRandom}.
     */
    public static String generateSecurePin6() {
        int pinNum = SECURE_RANDOM.nextInt(1_000_000);
        return String.format(Locale.ROOT, "%06d", pinNum);
    }

    /**
     * Sinh một chuỗi Nonce ngẫu nhiên 16 byte (32 ký tự hex) cho giao thức Challenge-Response.
     */
    public static String generateRandomNonce() {
        byte[] bytes = new byte[NONCE_LENGTH_BYTES];
        SECURE_RANDOM.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    /**
     * Dẫn xuất khóa {@link SecretKeySpec} 256-bit từ mã PIN/Passphrase bằng PBKDF2-HMAC-SHA256.
     * Không chấp nhận PIN rỗng (không sử dụng fallback cố định).
     */
    public static SecretKeySpec deriveAes256Key(String pinOrPassphrase) throws GeneralSecurityException {
        if (pinOrPassphrase == null || pinOrPassphrase.trim().isEmpty()) {
            throw new IllegalArgumentException("Mã PIN hoặc mật khẩu không được rỗng để dẫn xuất khóa AES-256!");
        }
        String cacheKey = pinOrPassphrase.trim();
        SecretKeySpec cached = AES_KEY_CACHE.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        String effectiveSecret = "VKU-PIN-" + cacheKey;
        SecretKeyFactory factory = SecretKeyFactory.getInstance(KEY_DERIVATION_ALGO);
        KeySpec spec = new PBEKeySpec(
                effectiveSecret.toCharArray(),
                DEFAULT_SALT,
                PBKDF2_ITERATIONS,
                KEY_LENGTH_BITS
        );
        byte[] keyBytes = factory.generateSecret(spec).getEncoded();
        SecretKeySpec derived = new SecretKeySpec(keyBytes, "AES");
        if (AES_KEY_CACHE.size() >= MAX_KEY_CACHE_ENTRIES) {
            AES_KEY_CACHE.clear();
        }
        AES_KEY_CACHE.put(cacheKey, derived);
        return derived;
    }

    /**
     * Dẫn xuất khóa cho HMAC-SHA256 Challenge-Response từ PIN của người dùng.
     */
    public static byte[] deriveHmacKey(String pinOrPassphrase) throws GeneralSecurityException {
        if (pinOrPassphrase == null || pinOrPassphrase.trim().isEmpty()) {
            throw new IllegalArgumentException("Mã PIN không được rỗng để dẫn xuất khóa xác thực HMAC!");
        }
        String cacheKey = pinOrPassphrase.trim();
        byte[] cached = HMAC_KEY_CACHE.get(cacheKey);
        if (cached != null) {
            return cached.clone();
        }
        String effectiveSecret = "VKU-AUTH-" + cacheKey;
        SecretKeyFactory factory = SecretKeyFactory.getInstance(KEY_DERIVATION_ALGO);
        KeySpec spec = new PBEKeySpec(
                effectiveSecret.toCharArray(),
                HMAC_SALT,
                PBKDF2_ITERATIONS,
                KEY_LENGTH_BITS
        );
        byte[] derived = factory.generateSecret(spec).getEncoded();
        if (HMAC_KEY_CACHE.size() >= MAX_KEY_CACHE_ENTRIES) {
            HMAC_KEY_CACHE.clear();
        }
        HMAC_KEY_CACHE.put(cacheKey, derived.clone());
        return derived;
    }

    /**
     * Tính toán phản hồi HMAC-SHA256 cho Challenge: {@code HMAC(key=PIN_derived, nonce|command)}.
     */
    public static String createChallengeResponse(String pin, String nonce, String command)
            throws GeneralSecurityException {
        if (pin == null || pin.trim().isEmpty()) {
            return "";
        }
        byte[] hmacKey = deriveHmacKey(pin);
        String message = (nonce == null ? "" : nonce.trim()) + "|" + (command == null ? "" : command.trim());
        Mac mac = Mac.getInstance(HMAC_ALGO);
        mac.init(new SecretKeySpec(hmacKey, HMAC_ALGO));
        byte[] rawHmac = mac.doFinal(message.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(rawHmac);
    }

    /**
     * Xác thực phản hồi Challenge-Response bằng so sánh thời gian không đổi {@link MessageDigest#isEqual}.
     */
    public static boolean verifyChallengeResponse(
            String expectedPin,
            String nonce,
            String command,
            String clientResponseHmac
    ) {
        if (expectedPin == null || expectedPin.trim().isEmpty()) {
            return true; // PIN không bật -> xác thực tự do
        }
        if (clientResponseHmac == null || clientResponseHmac.isBlank()) {
            return false;
        }
        try {
            String expectedHmac = createChallengeResponse(expectedPin, nonce, command);
            byte[] expectedBytes = expectedHmac.getBytes(StandardCharsets.UTF_8);
            byte[] clientBytes = clientResponseHmac.trim().getBytes(StandardCharsets.UTF_8);
            return MessageDigest.isEqual(expectedBytes, clientBytes);
        } catch (GeneralSecurityException e) {
            return false;
        }
    }

    /**
     * Mã hóa một mảng byte bằng AES-256-GCM.
     * Kết quả trả về có cấu trúc: {@code [12-byte IV] + [Ciphertext + 16-byte GCM Tag]}.
     */
    public static byte[] encryptBytes(byte[] plainBytes, int offset, int length, String pin)
            throws GeneralSecurityException {
        byte[] iv = new byte[GCM_IV_LENGTH_BYTES];
        SECURE_RANDOM.nextBytes(iv);

        SecretKeySpec keySpec = deriveAes256Key(pin);
        Cipher cipher = Cipher.getInstance(AES_GCM_TRANSFORMATION);
        cipher.init(Cipher.ENCRYPT_MODE, keySpec, new GCMParameterSpec(GCM_TAG_LENGTH_BITS, iv));

        byte[] cipherBytes = cipher.doFinal(plainBytes, offset, length);
        byte[] output = new byte[iv.length + cipherBytes.length];
        System.arraycopy(iv, 0, output, 0, iv.length);
        System.arraycopy(cipherBytes, 0, output, iv.length, cipherBytes.length);
        return output;
    }

    /**
     * Giải mã mảng byte đã được mã hóa bởi {@link #encryptBytes(byte[], int, int, String)}.
     */
    public static byte[] decryptBytes(byte[] ivAndCipherBytes, String pin) throws GeneralSecurityException {
        if (ivAndCipherBytes == null || ivAndCipherBytes.length <= GCM_IV_LENGTH_BYTES) {
            throw new GeneralSecurityException("Dữ liệu mã hóa AES-256-GCM không hợp lệ");
        }
        byte[] iv = Arrays.copyOfRange(ivAndCipherBytes, 0, GCM_IV_LENGTH_BYTES);
        SecretKeySpec keySpec = deriveAes256Key(pin);

        Cipher cipher = Cipher.getInstance(AES_GCM_TRANSFORMATION);
        cipher.init(Cipher.DECRYPT_MODE, keySpec, new GCMParameterSpec(GCM_TAG_LENGTH_BITS, iv));
        return cipher.doFinal(
                ivAndCipherBytes,
                GCM_IV_LENGTH_BYTES,
                ivAndCipherBytes.length - GCM_IV_LENGTH_BYTES
        );
    }

    /**
     * Mã hóa chuỗi văn bản UTF-8 sang chuỗi Base64 an toàn bằng AES-256-GCM (dùng cho Chat P2P bảo mật).
     */
    public static String encryptTextToBase64(String plainText, String pin) throws GeneralSecurityException {
        byte[] raw = (plainText == null ? "" : plainText).getBytes(StandardCharsets.UTF_8);
        byte[] encrypted = encryptBytes(raw, 0, raw.length, pin);
        return Base64.getEncoder().encodeToString(encrypted);
    }

    /**
     * Giải mã chuỗi Base64 về lại văn bản UTF-8 bằng AES-256-GCM.
     */
    public static String decryptTextFromBase64(String base64Cipher, String pin) throws GeneralSecurityException {
        byte[] decoded = Base64.getDecoder().decode(base64Cipher);
        byte[] plain = decryptBytes(decoded, pin);
        return new String(plain, StandardCharsets.UTF_8);
    }

    /**
     * [S2 ECDH]: Sinh cặp khóa tạm thời (Ephemeral EC KeyPair P-256) cho mỗi phiên trao đổi tin nhắn Chat.
     */
    public static KeyPair generateEcdhKeyPair() throws GeneralSecurityException {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("EC");
        kpg.initialize(256, SECURE_RANDOM);
        return kpg.generateKeyPair();
    }

    /**
     * [S2 ECDH]: Thỏa thuận khóa chung (KeyAgreement ECDH) giữa khóa bí mật cục bộ và khóa công khai X.509 của đối tác,
     * sau đó băm SHA-256 để thu được khóa phiên AES-256-GCM chuẩn 256-bit.
     */
    public static SecretKeySpec deriveEcdhAes256Key(PrivateKey myPrivateKey, byte[] peerPublicKeyBytes)
            throws GeneralSecurityException {
        return deriveEcdhAes256Key(myPrivateKey, peerPublicKeyBytes, null);
    }

    /**
     * Như {@link #deriveEcdhAes256Key(PrivateKey, byte[])} nhưng <b>gắn thêm PIN</b> vào khóa phiên:
     * {@code key = HMAC(deriveHmacKey(pin), label | ecdhSecret)}. Kẻ đứng giữa (MITM) không biết PIN sẽ
     * thỏa thuận ra khóa khác nên không thể giải mã hay giả mạo tin nhắn (GCM báo lỗi xác thực).
     * Khi {@code pin} rỗng, hành vi giữ nguyên như ECDH thuần (không chống được MITM chủ động).
     */
    public static SecretKeySpec deriveEcdhAes256Key(PrivateKey myPrivateKey, byte[] peerPublicKeyBytes, String pin)
            throws GeneralSecurityException {
        KeyFactory kf = KeyFactory.getInstance("EC");
        PublicKey peerPublicKey = kf.generatePublic(new X509EncodedKeySpec(peerPublicKeyBytes));

        KeyAgreement ka = KeyAgreement.getInstance("ECDH");
        ka.init(myPrivateKey);
        ka.doPhase(peerPublicKey, true);
        byte[] sharedSecret = ka.generateSecret();

        if (pin != null && !pin.trim().isEmpty()) {
            Mac mac = Mac.getInstance(HMAC_ALGO);
            mac.init(new SecretKeySpec(deriveHmacKey(pin), HMAC_ALGO));
            mac.update("VKU-P2P-ECDH-AES256-GCM-PIN-BOUND|".getBytes(StandardCharsets.UTF_8));
            return new SecretKeySpec(mac.doFinal(sharedSecret), "AES");
        }

        MessageDigest sha256 = HashUtil.newSha256Digest();
        sha256.update("VKU-P2P-ECDH-AES256-GCM".getBytes(StandardCharsets.UTF_8));
        byte[] keyBytes = sha256.digest(sharedSecret);
        return new SecretKeySpec(keyBytes, "AES");
    }

    /**
     * Mã hóa văn bản UTF-8 bằng khóa phiên AES-256-GCM đã thỏa thuận qua ECDH.
     */
    public static String encryptTextWithKey(String plainText, SecretKeySpec keySpec) throws GeneralSecurityException {
        byte[] plainBytes = (plainText == null ? "" : plainText).getBytes(StandardCharsets.UTF_8);
        byte[] iv = new byte[GCM_IV_LENGTH_BYTES];
        SECURE_RANDOM.nextBytes(iv);

        Cipher cipher = Cipher.getInstance(AES_GCM_TRANSFORMATION);
        cipher.init(Cipher.ENCRYPT_MODE, keySpec, new GCMParameterSpec(GCM_TAG_LENGTH_BITS, iv));
        byte[] cipherBytes = cipher.doFinal(plainBytes);

        byte[] output = new byte[iv.length + cipherBytes.length];
        System.arraycopy(iv, 0, output, 0, iv.length);
        System.arraycopy(cipherBytes, 0, output, iv.length, cipherBytes.length);
        return Base64.getEncoder().encodeToString(output);
    }

    /**
     * Giải mã chuỗi Base64 bằng khóa phiên AES-256-GCM đã thỏa thuận qua ECDH.
     */
    public static String decryptTextWithKey(String base64Cipher, SecretKeySpec keySpec) throws GeneralSecurityException {
        byte[] ivAndCipherBytes = Base64.getDecoder().decode(base64Cipher);
        if (ivAndCipherBytes.length <= GCM_IV_LENGTH_BYTES) {
            throw new GeneralSecurityException("Dữ liệu mã hóa AES-256-GCM không hợp lệ");
        }
        byte[] iv = Arrays.copyOfRange(ivAndCipherBytes, 0, GCM_IV_LENGTH_BYTES);
        Cipher cipher = Cipher.getInstance(AES_GCM_TRANSFORMATION);
        cipher.init(Cipher.DECRYPT_MODE, keySpec, new GCMParameterSpec(GCM_TAG_LENGTH_BITS, iv));
        byte[] plain = cipher.doFinal(
                ivAndCipherBytes,
                GCM_IV_LENGTH_BYTES,
                ivAndCipherBytes.length - GCM_IV_LENGTH_BYTES
        );
        return new String(plain, StandardCharsets.UTF_8);
    }

    public static String sha256Hex(byte[] data) {
        if (data == null) {
            return "";
        }
        MessageDigest md = HashUtil.newSha256Digest();
        return HashUtil.toHexString(md.digest(data));
    }

    public static String calculateFileSha256(File file) throws IOException {
        return HashUtil.calculateSHA256(file);
    }
}
