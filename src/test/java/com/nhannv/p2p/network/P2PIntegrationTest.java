package com.nhannv.p2p.network;

import com.nhannv.p2p.model.SharedFile;
import com.nhannv.p2p.util.SharedFolderManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class P2PIntegrationTest {

    private static final String TEST_PIN = "889900";
    private static final String TEST_IP = "192.168.1.88";

    private SharedFolderManager sharedFolderManager;
    private P2PServer p2pServer;
    private File testFolder;
    private File testFile;

    static class PipeChannel implements AutoCloseable {
        final PipedOutputStream clientOut = new PipedOutputStream();
        final PipedInputStream serverIn = new PipedInputStream(clientOut);
        final PipedOutputStream serverOut = new PipedOutputStream();
        final PipedInputStream clientIn = new PipedInputStream(serverOut);

        final DataInputStream serverDis = new DataInputStream(serverIn);
        final DataOutputStream serverDos = new DataOutputStream(serverOut);
        final DataInputStream clientDis = new DataInputStream(clientIn);
        final DataOutputStream clientDos = new DataOutputStream(clientOut);

        PipeChannel() throws IOException {
        }

        @Override
        public void close() throws IOException {
            clientOut.close();
            serverIn.close();
            serverOut.close();
            clientIn.close();
        }
    }

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws IOException {
        testFolder = tempDir.toFile();
        testFile = new File(testFolder, "test_payload.txt");
        Files.writeString(testFile.toPath(), "Antigravity P2P LAN Distributed Sharing Content 1234567890", StandardCharsets.UTF_8);

        sharedFolderManager = new SharedFolderManager();
        sharedFolderManager.setSharedFolder(testFolder);
        sharedFolderManager.scanAndHashSync();

        p2pServer = new P2PServer(18889, sharedFolderManager, null, null);
        p2pServer.updateSecurityPinConfig(true, TEST_PIN);
        p2pServer.setRunning(true);
    }

    @AfterEach
    void tearDown() {
        if (p2pServer != null) {
            p2pServer.stopServer();
        }
    }

    @Test
    void testSuccessfulChallengeResponseAuthentication() throws Exception {
        try (PipeChannel pipe = new PipeChannel()) {
            CompletableFuture<Boolean> serverFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return p2pServer.authenticateClient(pipe.serverDis, pipe.serverDos, TEST_IP, P2PServer.CMD_DOWNLOAD_CHUNK);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            CompletableFuture<Boolean> clientFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return P2PServer.performClientAuth(pipe.clientDis, pipe.clientDos, TEST_PIN, P2PServer.CMD_DOWNLOAD_CHUNK);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            assertTrue(serverFuture.get(3, TimeUnit.SECONDS), "Server must authenticate valid challenge response");
            assertTrue(clientFuture.get(3, TimeUnit.SECONDS), "Client must receive OK from server");
        }
    }

    @Test
    void testFailedAuthenticationWithWrongPin() throws Exception {
        try (PipeChannel pipe = new PipeChannel()) {
            CompletableFuture<Boolean> serverFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return p2pServer.authenticateClient(pipe.serverDis, pipe.serverDos, TEST_IP, P2PServer.CMD_DOWNLOAD_CHUNK);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            CompletableFuture<Boolean> clientFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return P2PServer.performClientAuth(pipe.clientDis, pipe.clientDos, "WRONG_PIN", P2PServer.CMD_DOWNLOAD_CHUNK);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            assertFalse(serverFuture.get(3, TimeUnit.SECONDS), "Server must reject invalid challenge response");
            assertFalse(clientFuture.get(3, TimeUnit.SECONDS), "Client must fail auth with wrong PIN");
        }
    }

    @Test
    void testIpLockoutAfterFiveFailedAttempts() throws Exception {
        String attackerIp = "192.168.1.99";

        // Try 5 failed attempts
        for (int i = 0; i < 5; i++) {
            try (PipeChannel pipe = new PipeChannel()) {
                CompletableFuture<Boolean> serverFuture = CompletableFuture.supplyAsync(() -> {
                    try {
                        return p2pServer.authenticateClient(pipe.serverDis, pipe.serverDos, attackerIp, P2PServer.CMD_DOWNLOAD_CHUNK);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                });

                CompletableFuture<Boolean> clientFuture = CompletableFuture.supplyAsync(() -> {
                    try {
                        return P2PServer.performClientAuth(pipe.clientDis, pipe.clientDos, "BAD_PIN_" + System.currentTimeMillis(), P2PServer.CMD_DOWNLOAD_CHUNK);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                });

                serverFuture.get(3, TimeUnit.SECONDS);
                clientFuture.get(3, TimeUnit.SECONDS);
            }
        }

        // Verify IP is locked
        assertTrue(p2pServer.isIpLocked(attackerIp), "IP must be locked after 5 failed attempts (S1 requirement)");

        // 6th attempt must be rejected immediately due to lockout
        try (PipeChannel pipe = new PipeChannel()) {
            CompletableFuture<Boolean> serverFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return p2pServer.authenticateClient(pipe.serverDis, pipe.serverDos, attackerIp, P2PServer.CMD_DOWNLOAD_CHUNK);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            CompletableFuture<Boolean> clientFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return P2PServer.performClientAuth(pipe.clientDis, pipe.clientDos, TEST_PIN, P2PServer.CMD_DOWNLOAD_CHUNK);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            assertFalse(serverFuture.get(3, TimeUnit.SECONDS), "Server must reject locked IP");
            java.util.concurrent.ExecutionException ex = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> clientFuture.get(3, TimeUnit.SECONDS));
            assertNotNull(ex.getCause());
            assertTrue(ex.getCause().getMessage().contains("bị khóa"));
        }
    }

    @Test
    void testListFilesProtocolOverStream() throws Exception {
        try (PipeChannel pipe = new PipeChannel()) {
            CompletableFuture<Void> serverFuture = CompletableFuture.runAsync(() -> {
                try {
                    p2pServer.handleListFilesCommand(pipe.serverDis, pipe.serverDos, TEST_IP);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            CompletableFuture<Integer> clientFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    boolean authOk = P2PServer.performClientAuth(pipe.clientDis, pipe.clientDos, TEST_PIN, P2PServer.CMD_LIST_FILES);
                    assertTrue(authOk);
                    int fileCount = pipe.clientDis.readInt();
                    for (int i = 0; i < fileCount; i++) {
                        String wire = pipe.clientDis.readUTF();
                        assertNotNull(wire);
                        assertTrue(wire.contains("test_payload.txt"));
                    }
                    return fileCount;
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            serverFuture.get(3, TimeUnit.SECONDS);
            int count = clientFuture.get(3, TimeUnit.SECONDS);
            assertEquals(1, count);
        }
    }

    @Test
    void testDownloadChunkProtocolOverStream() throws Exception {
        try (PipeChannel pipe = new PipeChannel()) {
            CompletableFuture<Void> serverFuture = CompletableFuture.runAsync(() -> {
                try {
                    p2pServer.handleDownloadChunkCommand(pipe.serverDis, pipe.serverDos, TEST_IP);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            CompletableFuture<String> clientFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    // 1. Send chunk request arguments
                    pipe.clientDos.writeUTF(testFile.getName());
                    pipe.clientDos.writeLong(0);  // offset
                    pipe.clientDos.writeLong(10); // length (10 bytes)
                    pipe.clientDos.flush();

                    // 2. Auth with PIN
                    boolean authOk = P2PServer.performClientAuth(pipe.clientDis, pipe.clientDos, TEST_PIN, P2PServer.CMD_DOWNLOAD_CHUNK);
                    assertTrue(authOk);

                    // 3. Read metadata header
                    long remoteTotal = pipe.clientDis.readLong();
                    assertEquals(testFile.length(), remoteTotal);

                    long actualChunkLen = pipe.clientDis.readLong();
                    assertEquals(10L, actualChunkLen);

                    String sha256 = pipe.clientDis.readUTF();
                    assertNotNull(sha256);

                    // 4. Read raw chunk
                    byte[] chunk = new byte[(int) actualChunkLen];
                    pipe.clientDis.readFully(chunk);
                    return new String(chunk, StandardCharsets.UTF_8);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            serverFuture.get(3, TimeUnit.SECONDS);
            String chunkContent = clientFuture.get(3, TimeUnit.SECONDS);
            assertEquals("Antigravit", chunkContent);
        }
    }

    @Test
    void testEcdhEncryptedChatProtocolOverStream() throws Exception {
        CompletableFuture<String> receivedSender = new CompletableFuture<>();
        CompletableFuture<String> receivedMessage = new CompletableFuture<>();
        p2pServer.setChatMessageCallback((sender, msg) -> {
            receivedSender.complete(sender);
            receivedMessage.complete(msg);
        });

        String expectedMessage = "Xin chào Peer! Tin nhắn mã hóa tự động qua ECDH P-256 + AES-256-GCM.";
        try (PipeChannel pipe = new PipeChannel()) {
            CompletableFuture<Void> serverFuture = CompletableFuture.runAsync(() -> {
                try {
                    p2pServer.handleChatMessageCommand(pipe.serverDis, pipe.serverDos, TEST_IP);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            CompletableFuture<Void> clientFuture = CompletableFuture.runAsync(() -> {
                try {
                    P2PServer.sendChatPayloadOverStream(pipe.clientDis, pipe.clientDos, "Laptop-A", expectedMessage, TEST_PIN);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });

            serverFuture.get(3, TimeUnit.SECONDS);
            clientFuture.get(3, TimeUnit.SECONDS);

            assertEquals("Laptop-A (" + TEST_IP + ")", receivedSender.get(2, TimeUnit.SECONDS));
            assertEquals(expectedMessage, receivedMessage.get(2, TimeUnit.SECONDS));
        }
    }

    @Test
    void testChatRejectedWithWrongPin() throws Exception {
        CompletableFuture<String> receivedMessage = new CompletableFuture<>();
        p2pServer.setChatMessageCallback((sender, msg) -> receivedMessage.complete(msg));

        try (PipeChannel pipe = new PipeChannel()) {
            CompletableFuture<Void> serverFuture = CompletableFuture.runAsync(() -> {
                try {
                    p2pServer.handleChatMessageCommand(pipe.serverDis, pipe.serverDos, TEST_IP);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            Exception clientError = assertThrows(Exception.class, () ->
                    P2PServer.sendChatPayloadOverStream(pipe.clientDis, pipe.clientDos, "Intruder", "hi", "000000"));
            assertTrue(clientError.getMessage().contains("PIN"), clientError.getMessage());

            serverFuture.get(3, TimeUnit.SECONDS);
            assertFalse(receivedMessage.isDone(), "Tin nhắn từ client sai PIN không được chuyển tới UI");
        }
    }

    @Test
    void testChatWorksWhenServerPinDisabled() throws Exception {
        p2pServer.updateSecurityPinConfig(false, "");
        CompletableFuture<String> receivedMessage = new CompletableFuture<>();
        p2pServer.setChatMessageCallback((sender, msg) -> receivedMessage.complete(msg));

        try (PipeChannel pipe = new PipeChannel()) {
            CompletableFuture<Void> serverFuture = CompletableFuture.runAsync(() -> {
                try {
                    p2pServer.handleChatMessageCommand(pipe.serverDis, pipe.serverDos, TEST_IP);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            // Client có lưu PIN của peer khác nhưng server đích không bật PIN -> vẫn phải chat được
            CompletableFuture<Void> clientFuture = CompletableFuture.runAsync(() -> {
                try {
                    P2PServer.sendChatPayloadOverStream(pipe.clientDis, pipe.clientDos, "Laptop-B", "xin chao", "123456");
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            serverFuture.get(3, TimeUnit.SECONDS);
            clientFuture.get(3, TimeUnit.SECONDS);
            assertEquals("xin chao", receivedMessage.get(2, TimeUnit.SECONDS));
        }
    }

    @Test
    void testSanitizeDisplayName() {
        assertEquals("Peer", P2PServer.sanitizeDisplayName("  \n\t "));
        assertEquals("a b", P2PServer.sanitizeDisplayName("a\nb"));
        assertEquals(64, P2PServer.sanitizeDisplayName("x".repeat(500)).length());
    }
}
