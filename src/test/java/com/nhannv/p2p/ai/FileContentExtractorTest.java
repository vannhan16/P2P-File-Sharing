package com.nhannv.p2p.ai;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class FileContentExtractorTest {

    @Test
    void testUtf8BoundaryTrimming() {
        // Multi-byte character: 'ế' is 0xEA, 0xBA, 0xBF (3 bytes in UTF-8)
        byte[] charBytes = "ế".getBytes(StandardCharsets.UTF_8);
        assertEquals(3, charBytes.length);

        // Buffer ending with the first 2 bytes of 'ế' (sliced in half)
        byte[] buffer = new byte[12];
        for (int i = 0; i < 10; i++) {
            buffer[i] = 'a';
        }
        buffer[10] = charBytes[0];
        buffer[11] = charBytes[1]; // missing the 3rd byte

        String decoded = FileContentExtractor.safeDecodeUtf8(buffer, buffer.length);
        assertNotNull(decoded);
        assertEquals("aaaaaaaaaa", decoded); // Sliced bytes safely trimmed
    }

    @Test
    void testExtractTextFileSnippet(@TempDir Path tempDir) throws IOException {
        Path textFile = tempDir.resolve("sample.txt");
        Files.writeString(textFile, "Dòng 1: Giới thiệu hệ thống P2P.\nDòng 2: Kiến trúc không máy chủ.", StandardCharsets.UTF_8);

        String snippet = FileContentExtractor.extractSnippet(textFile.toFile());
        assertNotNull(snippet);
        assertTrue(snippet.contains("Giới thiệu hệ thống P2P"));
        assertTrue(snippet.contains("Kiến trúc không máy chủ"));
    }

    @Test
    void testDetectSensitiveWarning() {
        String safeText = "Đây là tài liệu hướng dẫn sử dụng phần mềm P2P.";
        assertTrue(FileContentExtractor.detectSensitiveWarning("manual.txt", safeText).isEmpty());

        String textWithKey = "export GEMINI_API_KEY=AIzaSyD-1234567890abcdef";
        String warning1 = FileContentExtractor.detectSensitiveWarning("script.sh", textWithKey);
        assertFalse(warning1.isEmpty());

        String textWithPass = "db.password = secretP@ssw0rd!123";
        String warning2 = FileContentExtractor.detectSensitiveWarning("db.conf", textWithPass);
        assertFalse(warning2.isEmpty());

        String textWithPrivateKey = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA...";
        String warning3 = FileContentExtractor.detectSensitiveWarning("key.pem", textWithPrivateKey);
        assertFalse(warning3.isEmpty());
    }
}
