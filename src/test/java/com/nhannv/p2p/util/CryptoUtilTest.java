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
