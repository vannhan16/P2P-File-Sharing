package com.nhannv.p2p.ai;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class GeminiJsonTest {

    @Test
    void testToJsonStringEscapesControlChars() {
        // String with null, newline, bell, tab, quotes
        String input = "Line 1\nLine 2\t\"quoted\"\0\u0007\\back";
        String json = GeminiAIService.toJsonString(input);

        assertTrue(json.startsWith("\""));
        assertTrue(json.endsWith("\""));
        assertTrue(json.contains("\\n"));
        assertTrue(json.contains("\\t"));
        assertTrue(json.contains("\\\"quoted\\\""));
        assertTrue(json.contains("\\u0000")); // Null byte escaped to \\u0000
        assertTrue(json.contains("\\u0007")); // Bell byte escaped to \\u0007
        assertTrue(json.contains("\\\\back"));
    }

    @Test
    void testReadUnescapedJsonStringWithUnicode() {
        // Raw JSON text field with \u0111 (đ), \u00e1 (á), quotes and newlines
        String jsonField = "\"Ti\\u00eau \\u0111\\u1ec1: B\\u00e1o c\\u00e1o\\nN\\u1ed9i dung: \\\"B\\u1ea3o m\\u1eadt\\\"\"";
        String decoded = GeminiAIService.readUnescapedJsonString(jsonField, 1);

        assertNotNull(decoded);
        assertTrue(decoded.contains("Tiêu đề: Báo cáo"));
        assertTrue(decoded.contains("Nội dung: \"Bảo mật\""));
    }

    @Test
    void testExtractFirstTextFieldFromJson() {
        String mockResponse = "{\n" +
                "  \"candidates\": [{\n" +
                "    \"content\": {\n" +
                "      \"parts\": [{\n" +
                "        \"text\": \"TAGS: [p2p, network, security]\\nSUMMARY: H\\u1ec7 th\\u1ed1ng chia s\\u1ebb t\\u1ec7p P2P\"\n" +
                "      }]\n" +
                "    }\n" +
                "  }]\n" +
                "}";

        String text = GeminiAIService.extractFirstTextFieldFromJson(mockResponse);
        assertNotNull(text);
        assertTrue(text.contains("TAGS: [p2p, network, security]"));
        assertTrue(text.contains("Hệ thống chia sẻ tệp P2P"));
    }
}
