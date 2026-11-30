package com.nhannv.p2p.model;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SharedFileTest {

    @Test
    void testWireLineRoundTripNormalFile() {
        SharedFile file = new SharedFile(
                "Document.pdf",
                1024L * 1024L,
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                "192.168.1.50:8889",
                "Alice",
                List.of("192.168.1.50:8889"),
                "pdf, report",
                "Summary of quarterly report",
                ""
        );

        String wire = file.toWireLine();
        SharedFile parsed = SharedFile.fromWireLine(wire, "192.168.1.50:8889");

        assertNotNull(parsed);
        assertEquals(file.name(), parsed.name());
        assertEquals(file.size(), parsed.size());
        assertEquals(file.sha256Hash(), parsed.sha256Hash());
        assertEquals(file.aiTags(), parsed.aiTags());
        assertEquals(file.aiSummary(), parsed.aiSummary());
        assertEquals("", parsed.sensitiveWarning());
    }

    @Test
    void testSensitiveFileMasksTagsAndSummaryOnWireLine() {
        // S3 requirement: With file having sensitiveWarning, do NOT broadcast summary or tags!
        SharedFile sensitiveFile = new SharedFile(
                "credentials.env",
                2048L,
                "aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
                "192.168.1.100:8889",
                "Bob",
                List.of("192.168.1.100:8889"),
                "password, api-key",
                "This file contains production database passwords and secrets",
                "Phát hiện khóa API hoặc mật khẩu nhạy cảm"
        );

        assertTrue(sensitiveFile.hasSensitiveWarning());
        String wire = sensitiveFile.toWireLine();

        // Check that secret tags and summary were stripped from wire line
        assertFalse(wire.contains("password"));
        assertFalse(wire.contains("database passwords and secrets"));

        SharedFile parsed = SharedFile.fromWireLine(wire, "192.168.1.100:8889");
        assertNotNull(parsed);
        assertEquals("credentials.env", parsed.name());
        assertTrue(parsed.aiTags().isEmpty());
        assertEquals("", parsed.aiSummary());
    }

    @Test
    void testFormatSize() {
        assertEquals("500 B", SharedFile.formatSize(500));
        assertEquals("1.00 KB", SharedFile.formatSize(1024));
        assertEquals("1.50 MB", SharedFile.formatSize((long) (1.5 * 1024 * 1024)));
        assertEquals("2.00 GB", SharedFile.formatSize(2L * 1024 * 1024 * 1024));
    }
}
