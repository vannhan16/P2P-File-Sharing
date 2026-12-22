package com.nhannv.p2p.util;

import com.nhannv.p2p.model.TransferHistoryItem;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HistoryCsvExporterTest {

    private static TransferHistoryItem item(String fileName) {
        return new TransferHistoryItem("2026-12-16 10:00:00", fileName, 2048L, "192.168.1.5:8888",
                "Nhận (Pull)", 12.5, 340L, "Hợp lệ");
    }

    @Test
    void exportsUtf8WithBomAndHeader(@TempDir File dir) throws Exception {
        File out = new File(dir, "report.csv");
        HistoryCsvExporter.export(out, List.of(item("báo cáo.pdf")));

        byte[] bytes = Files.readAllBytes(out.toPath());
        assertEquals((byte) 0xEF, bytes[0]);
        assertEquals((byte) 0xBB, bytes[1]);
        assertEquals((byte) 0xBF, bytes[2]);
        String text = new String(bytes, 3, bytes.length - 3, StandardCharsets.UTF_8);
        assertTrue(text.startsWith(TransferHistoryItem.csvHeader()));
        assertTrue(text.contains("báo cáo.pdf"));
    }

    @Test
    void neutralizesFormulaInjectionInFileName() {
        for (String evil : new String[]{"=HYPERLINK(\"http://evil\",\"x\")", "+cmd|' /C calc'!A0", "-2+3", "@SUM(A1)"}) {
            String row = item(evil).toCsvRow();
            String secondField = row.split(",", 3)[1];
            assertFalse(secondField.startsWith("=") || secondField.startsWith("+")
                            || secondField.startsWith("-") || secondField.startsWith("@"),
                    "Trường tên tệp không được bắt đầu bằng ký tự công thức: " + secondField);
            assertTrue(secondField.startsWith("'") || secondField.startsWith("\"'"), secondField);
        }
    }

    @Test
    void keepsNormalNamesUntouchedAndQuotesSpecialChars() {
        assertTrue(item("report.pdf").toCsvRow().contains(",report.pdf,"));
        assertTrue(item("a,b.txt").toCsvRow().contains("\"a,b.txt\""));
        assertTrue(item("line1\rline2").toCsvRow().contains("\"line1\rline2\""));
    }
}
