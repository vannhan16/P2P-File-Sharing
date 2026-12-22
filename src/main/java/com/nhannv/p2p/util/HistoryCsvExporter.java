package com.nhannv.p2p.util;

import com.nhannv.p2p.model.TransferHistoryItem;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Ghi lịch sử truyền tải ra CSV UTF-8 có BOM (để Excel mở đúng tiếng Việt). Tách khỏi UI để kiểm thử được. */
public final class HistoryCsvExporter {

    private HistoryCsvExporter() {
    }

    public static void export(File target, List<TransferHistoryItem> items) throws IOException {
        try (FileOutputStream fos = new FileOutputStream(target);
             BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(fos, StandardCharsets.UTF_8))) {
            fos.write(new byte[]{(byte) 0xEF, (byte) 0xBB, (byte) 0xBF});
            writer.write(TransferHistoryItem.csvHeader());
            writer.newLine();
            for (TransferHistoryItem item : items) {
                writer.write(item.toCsvRow());
                writer.newLine();
            }
            writer.flush();
        }
    }
}
