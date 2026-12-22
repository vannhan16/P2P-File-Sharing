package com.nhannv.p2p.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PeerPinStoreTest {

    @Test
    void normalizesDefaultPortAndCase() {
        assertEquals("192.168.1.5", PeerPinStore.normalize("192.168.1.5:8889"));
        assertEquals("192.168.1.5", PeerPinStore.normalize(" 192.168.1.5 "));
        assertEquals("192.168.1.5:9000", PeerPinStore.normalize("192.168.1.5:9000"));
        assertEquals("host.example", PeerPinStore.normalize("HOST.example"));
        assertEquals("", PeerPinStore.normalize("  "));
    }

    @Test
    void perPeerPinOverridesDefault() {
        PeerPinStore store = new PeerPinStore();
        store.remember("192.168.1.5", " 123456 ");
        store.remember("192.168.1.6:8889", "654321");

        assertEquals("123456", store.resolve("192.168.1.5:8889", "000000"));
        assertEquals("654321", store.resolve("192.168.1.6", "000000"));
        assertEquals("000000", store.resolve("192.168.1.7", "000000"), "Máy chưa lưu PIN -> dùng PIN mặc định");
        assertEquals("", store.resolve("192.168.1.7", null));
    }

    @Test
    void ignoresBlankValuesAndCanForget() {
        PeerPinStore store = new PeerPinStore();
        store.remember("", "111111");
        store.remember("10.0.0.1", "  ");
        assertTrue(store.find("10.0.0.1").isEmpty());

        store.remember("10.0.0.1", "222222");
        assertEquals("222222", store.find("10.0.0.1:8889").orElseThrow());
        store.forget("10.0.0.1");
        assertTrue(store.find("10.0.0.1").isEmpty());
    }
}
