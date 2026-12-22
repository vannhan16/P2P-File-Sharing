package com.nhannv.p2p.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class CryptoUtilTest {

    @Test
    void testEcdhKeyIsBoundToPin() throws Exception {
        java.security.KeyPair a = CryptoUtil.generateEcdhKeyPair();
        java.security.KeyPair b = CryptoUtil.generateEcdhKeyPair();

        var keyA = CryptoUtil.deriveEcdhAes256Key(a.getPrivate(), b.getPublic().getEncoded(), "123456");
        var keyB = CryptoUtil.deriveEcdhAes256Key(b.getPrivate(), a.getPublic().getEncoded(), "123456");
        assertArrayEquals(keyA.getEncoded(), keyB.getEncoded(), "Cùng PIN -> cùng khóa phiên");

        var keyWrongPin = CryptoUtil.deriveEcdhAes256Key(b.getPrivate(), a.getPublic().getEncoded(), "654321");
        assertFalse(java.util.Arrays.equals(keyA.getEncoded(), keyWrongPin.getEncoded()), "Khác PIN -> khác khóa (chống MITM)");

        var keyNoPin = CryptoUtil.deriveEcdhAes256Key(b.getPrivate(), a.getPublic().getEncoded());
        assertFalse(java.util.Arrays.equals(keyA.getEncoded(), keyNoPin.getEncoded()));

        String cipher = CryptoUtil.encryptTextWithKey("bí mật", keyA);
        assertEquals("bí mật", CryptoUtil.decryptTextWithKey(cipher, keyB));
        assertThrows(java.security.GeneralSecurityException.class, () -> CryptoUtil.decryptTextWithKey(cipher, keyWrongPin));
    }

    @Test
    void testLocalSecretStoreEncryptsForReal(@TempDir Path tempDir) throws Exception {
        LocalSecretStore store = new LocalSecretStore(tempDir.resolve("keys").resolve("local-secret.key"));
        String secret = "AIzaSy-fake-gemini-key-0123456789";

        String stored = store.protect(secret);
        assertTrue(LocalSecretStore.isProtectedFormat(stored));
        assertFalse(stored.contains(secret));
        assertNotEquals(java.util.Base64.getEncoder().encodeToString(secret.getBytes(StandardCharsets.UTF_8)), stored);
        assertEquals(secret, store.reveal(stored));

        // Instance mới đọc lại cùng file khóa vẫn giải mã được
        assertEquals(secret, new LocalSecretStore(tempDir.resolve("keys").resolve("local-secret.key")).reveal(stored));

        // Hai lần mã hóa cùng bản rõ cho ra bản mã khác nhau (IV ngẫu nhiên)
        assertNotEquals(stored, store.protect(secret));

        // Khóa khác -> không giải mã được
        LocalSecretStore other = new LocalSecretStore(tempDir.resolve("other.key"));
        assertThrows(java.security.GeneralSecurityException.class, () -> other.reveal(stored));
    }

    @Test
    void testLocalSecretStoreReadsLegacyBase64(@TempDir Path tempDir) throws Exception {
        LocalSecretStore store = new LocalSecretStore(tempDir.resolve("k.key"));
        String legacy = java.util.Base64.getEncoder().encodeToString("old-key".getBytes(StandardCharsets.UTF_8));
        assertTrue(LocalSecretStore.isLegacyFormat(legacy));
        assertEquals("old-key", store.reveal(legacy));
    }

    @Test
    void testGenerateSecurePin6() {
        for (int i = 0; i < 20; i++) {
            String pin = CryptoUtil.generateSecurePin6();
            assertNotNull(pin);
            assertEquals(6, pin.length());
            assertTrue(pin.matches("\\d{6}"), "PIN must consist of exactly 6 digits: " + pin);
        }
    }

    @Test
    void testChallengeResponseAuthentication() throws Exception {
        String pin = "584912";
        String nonce = CryptoUtil.generateRandomNonce();
        String command = "DOWNLOAD_FILE";

        // Client creates response
        String response = CryptoUtil.createChallengeResponse(pin, nonce, command);
        assertNotNull(response);
        assertFalse(response.isBlank());

        // Server verifies response
        boolean valid = CryptoUtil.verifyChallengeResponse(pin, nonce, command, response);
        assertTrue(valid, "Challenge response must be verified as valid with matching PIN");

        // Wrong PIN must fail
        boolean invalidPin = CryptoUtil.verifyChallengeResponse("999999", nonce, command, response);
        assertFalse(invalidPin, "Verification must fail with wrong PIN");

        // Wrong command must fail
        boolean invalidCmd = CryptoUtil.verifyChallengeResponse(pin, nonce, "LIST_FILES", response);
        assertFalse(invalidCmd, "Verification must fail with mismatched command");

        // Tampered nonce must fail
        boolean invalidNonce = CryptoUtil.verifyChallengeResponse(pin, nonce + "tamper", command, response);
        assertFalse(invalidNonce, "Verification must fail with tampered nonce");
    }

    @Test
    void testAesGcmEncryptionDecryption() throws Exception {
        String pin = "SecurePassphrase123";
        String plaintext = "Xin chào! Đây là tin nhắn P2P mã hóa đầu cuối.";

        String encrypted = CryptoUtil.encryptTextToBase64(plaintext, pin);
        assertNotNull(encrypted);
        assertNotEquals(plaintext, encrypted);

        String decrypted = CryptoUtil.decryptTextFromBase64(encrypted, pin);
        assertEquals(plaintext, decrypted);

        // Decryption with incorrect PIN fails with Exception
        assertThrows(Exception.class, () -> {
            CryptoUtil.decryptTextFromBase64(encrypted, "WrongPIN");
        });
    }

    @Test
    void testSha256FileAndBytes(@TempDir Path tempDir) throws IOException {
        byte[] data = "Hello Antigravity P2P".getBytes(StandardCharsets.UTF_8);
        Path sampleFile = tempDir.resolve("test.txt");
        Files.write(sampleFile, data);

        String byteHash = CryptoUtil.sha256Hex(data);
        String fileHash = CryptoUtil.calculateFileSha256(sampleFile.toFile());

        assertNotNull(byteHash);
        assertEquals(64, byteHash.length());
        assertEquals(byteHash, fileHash);
    }
}
