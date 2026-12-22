package com.nhannv.p2p.util;

import com.nhannv.p2p.model.SharedFile;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SharedFileSearchTest {

    private static SharedFile file(String name, String owner) {
        return new SharedFile(name, 1024L, "abc123def456", owner, "192.168.1.10");
    }

    @Test
    void blankKeywordMatchesEverything() {
        assertTrue(SharedFileSearch.matches(file("a.txt", "May-A"), null));
        assertTrue(SharedFileSearch.matches(file("a.txt", "May-A"), "   "));
    }

    @Test
    void matchesNameOwnerIpAndHashCaseInsensitive() {
        SharedFile f = file("BaoCao.PDF", "Laptop-Nam");
        assertTrue(SharedFileSearch.matches(f, "baocao"));
        assertTrue(SharedFileSearch.matches(f, "laptop-nam"));
        assertTrue(SharedFileSearch.matches(f, "192.168.1.10"));
        assertTrue(SharedFileSearch.matches(f, "ABC123"));
        assertFalse(SharedFileSearch.matches(f, "khongtontai"));
    }

    @Test
    void accentInsensitiveVietnameseSearch() {
        SharedFile f = file("báo cáo đồ án mạng máy tính.docx", "Máy-Của-Nam");
        assertTrue(SharedFileSearch.matches(f, "bao cao do an"));
        assertTrue(SharedFileSearch.matches(f, "đồ án"));
        assertTrue(SharedFileSearch.matches(f, "may tinh mang"), "Khớp mọi token dù khác thứ tự");
        assertFalse(SharedFileSearch.matches(f, "bao cao tai chinh"));
    }
}
