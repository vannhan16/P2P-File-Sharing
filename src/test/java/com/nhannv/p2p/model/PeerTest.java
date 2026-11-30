package com.nhannv.p2p.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PeerTest {

    @Test
    void testParseHostPort() {
        Peer.HostPort hp1 = Peer.parseHostPort("192.168.1.50:8889", 8889);
        assertEquals("192.168.1.50", hp1.host());
        assertEquals(8889, hp1.port());

        Peer.HostPort hp2 = Peer.parseHostPort("26.45.12.88", 8889);
        assertEquals("26.45.12.88", hp2.host());
        assertEquals(8889, hp2.port());

        Peer.HostPort hp3 = Peer.parseHostPort("0.tcp.ap.ngrok.io:15432", 8889);
        assertEquals("0.tcp.ap.ngrok.io", hp3.host());
        assertEquals(15432, hp3.port());

        // IPv6 address
        Peer.HostPort hp4 = Peer.parseHostPort("[fe80::1]:8889", 8889);
        assertEquals("[fe80::1]", hp4.host());
        assertEquals(8889, hp4.port());
    }

    @Test
    void testParseInviteToken() {
        Peer.InviteToken it1 = Peer.parseInviteToken("192.168.1.100:8889#123456", 8889);
        assertEquals("192.168.1.100", it1.host());
        assertEquals(8889, it1.port());
        assertEquals("123456", it1.pin());

        Peer.InviteToken it2 = Peer.parseInviteToken("26.10.20.30#SECRET", 8889);
        assertEquals("26.10.20.30", it2.host());
        assertEquals(8889, it2.port());
        assertEquals("SECRET", it2.pin());

        Peer.InviteToken it3 = Peer.parseInviteToken("192.168.1.200:9999", 8889);
        assertEquals("192.168.1.200", it3.host());
        assertEquals(9999, it3.port());
        assertTrue(it3.pin().isEmpty());
    }

    @Test
    void testPeerEqualityAndDisplay() {
        Peer p1 = new Peer("192.168.1.50", 8889, "WorkPC", System.currentTimeMillis(), true, 12L);
        Peer p2 = new Peer("192.168.1.50", 8889, "WorkPC-OtherName", System.currentTimeMillis(), true, 50L);

        assertEquals(p1, p2);
        assertEquals(p1.hashCode(), p2.hashCode());
        assertEquals("192.168.1.50", p1.endpoint());
    }
}
