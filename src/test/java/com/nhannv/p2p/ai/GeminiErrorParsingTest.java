package com.nhannv.p2p.ai;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class GeminiErrorParsingTest {

    @Test
    void extractsMessageFromGoogleErrorJson() {
        String body = "{\"error\":{\"code\":404,\"message\":\"models/gemini-2.0-flash is no longer available. Use gemini-3.6-flash\",\"status\":\"NOT_FOUND\"}}";
        assertEquals("models/gemini-2.0-flash is no longer available. Use gemini-3.6-flash",
                GeminiAIService.extractErrorMessage(body));
    }

    @Test
    void handlesMissingOrMalformedBodies() {
        assertEquals("", GeminiAIService.extractErrorMessage(null));
        assertEquals("", GeminiAIService.extractErrorMessage("not json"));
        assertEquals("", GeminiAIService.extractErrorMessage("{\"message\"}"));
    }

    @Test
    void truncatesVeryLongMessages() {
        String body = "{\"error\":{\"message\":\"" + "x".repeat(1000) + "\"}}";
        assertTrue(GeminiAIService.extractErrorMessage(body).length() <= 241);
    }

    @Test
    void testConnectionWithoutKeyReportsMissingKey() {
        assertEquals("Chưa có API key.", new GeminiAIService("").testConnection());
    }

    @Test
    void defaultModelIsNotTheShutDownGemini20() {
        assertNotEquals("gemini-2.0-flash", GeminiAIService.DEFAULT_MODEL);
    }
}
