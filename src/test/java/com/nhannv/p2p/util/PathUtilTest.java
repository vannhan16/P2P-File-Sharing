package com.nhannv.p2p.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class PathUtilTest {

    @Test
    void testSanitizeFilenameForbiddenCharacters() {
        String input = "file:name*with?illegal\"chars<and>pipes|end.txt";
        String sanitized = PathUtil.sanitizeFileName(input);

        assertFalse(sanitized.contains(":"));
        assertFalse(sanitized.contains("*"));
        assertFalse(sanitized.contains("?"));
        assertFalse(sanitized.contains("\""));
        assertFalse(sanitized.contains("<"));
        assertFalse(sanitized.contains(">"));
        assertFalse(sanitized.contains("|"));
        assertTrue(sanitized.endsWith(".txt"));
    }

    @Test
    void testSanitizeDirectoryTraversal() {
        String malicious = "../../Windows/System32/calc.exe";
        String sanitized = PathUtil.sanitizeFileName(malicious);

        assertFalse(sanitized.contains("/"));
        assertFalse(sanitized.contains("\\"));
        assertFalse(sanitized.contains(".."));
        assertEquals("calc.exe", sanitized);
    }

    @Test
    void testSanitizeWindowsReservedNames() {
        assertEquals("p2p_CON.txt", PathUtil.sanitizeFileName("CON.txt"));
        assertEquals("p2p_NUL.dat", PathUtil.sanitizeFileName("NUL.dat"));
        assertEquals("p2p_AUX", PathUtil.sanitizeFileName("AUX"));
        assertEquals("p2p_com1.log", PathUtil.sanitizeFileName("com1.log"));
    }

    @Test
    void testSanitizeTrailingDotsAndSpaces() {
        assertEquals("test_file", PathUtil.sanitizeFileName("test_file...   "));
        assertEquals("document.pdf", PathUtil.sanitizeFileName("document.pdf."));
    }

    @Test
    void testIsPotentiallyDangerousFile() {
        assertTrue(PathUtil.isPotentiallyDangerousFile("setup.exe"));
        assertTrue(PathUtil.isPotentiallyDangerousFile("script.bat"));
        assertTrue(PathUtil.isPotentiallyDangerousFile("payload.ps1"));
        assertTrue(PathUtil.isPotentiallyDangerousFile("installer.msi"));
        assertTrue(PathUtil.isPotentiallyDangerousFile("library.jar"));
        assertTrue(PathUtil.isPotentiallyDangerousFile("test.VBS"));

        assertFalse(PathUtil.isPotentiallyDangerousFile("report.pdf"));
        assertFalse(PathUtil.isPotentiallyDangerousFile("photo.png"));
        assertFalse(PathUtil.isPotentiallyDangerousFile("source.java"));
    }

    @Test
    void testResolveSafeOutputFile(@TempDir Path tempDir) throws IOException {
        Path existing = tempDir.resolve("sample.txt");
        Files.writeString(existing, "hello");

        File resolved = PathUtil.resolveSafeOutputFile(tempDir, "sample.txt");
        assertNotEquals(existing.toFile(), resolved);
        assertEquals("sample (1).txt", resolved.getName());

        // Create the collision and resolve again
        Files.writeString(resolved.toPath(), "world");
        File resolved2 = PathUtil.resolveSafeOutputFile(tempDir, "sample.txt");
        assertEquals("sample (2).txt", resolved2.getName());
    }
}
