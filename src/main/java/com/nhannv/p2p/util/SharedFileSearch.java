package com.nhannv.p2p.util;

import com.nhannv.p2p.ai.HeuristicOfflineAIService;
import com.nhannv.p2p.model.SharedFile;

import java.util.Locale;

/**
 * Tìm kiếm ngữ nghĩa đa từ khóa, không phân biệt dấu tiếng Việt, trên danh sách tệp chia sẻ.
 * (Tách ra khỏi {@code MainController} để dùng lại và kiểm thử độc lập, không phụ thuộc JavaFX.)
 *
 * <p>So khớp đồng thời trên {@code fileName}, {@code aiTags}, {@code aiSummary}, {@code ownerName},
 * {@code ownerIp} và {@code sha256Hash}.</p>
 */
public final class SharedFileSearch {

    private SharedFileSearch() {
    }

    public static boolean matches(SharedFile file, String keyword) {
        if (keyword == null || keyword.isBlank()) {
            return true;
        }
        String rawCorpus = (file.fileName() + " "
                + file.aiTags() + " "
                + file.aiSummary() + " "
                + file.ownerName() + " "
                + file.ownerIp() + " "
                + file.sha256Hash()).toLowerCase(Locale.ROOT);

        String lowerKeyword = keyword.toLowerCase(Locale.ROOT).trim();
        if (rawCorpus.contains(lowerKeyword)) {
            return true;
        }

        String normalizedCorpus = HeuristicOfflineAIService.stripVietnameseAccents(rawCorpus);
        String normalizedQuery = HeuristicOfflineAIService.stripVietnameseAccents(lowerKeyword);
        if (normalizedCorpus.contains(normalizedQuery)) {
            return true;
        }

        // Tách câu truy vấn tự nhiên thành các token và yêu cầu khớp tất cả các từ khóa chính
        String[] tokens = normalizedQuery.split("\\s+");
        if (tokens.length > 1) {
            for (String token : tokens) {
                if (token.length() >= 2 && !normalizedCorpus.contains(token)) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }
}
