package com.nhannv.p2p.util;

import com.nhannv.p2p.model.Peer;

import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lưu mã PIN <b>theo từng thiết bị</b> (mỗi máy tự sinh PIN riêng nên một ô PIN chung không đủ dùng).
 * Khóa là chuỗi endpoint đã chuẩn hóa ({@code host} hoặc {@code host:port} nếu khác cổng mặc định).
 * PIN chỉ giữ trong bộ nhớ (không ghi ra đĩa).
 */
public final class PeerPinStore {

    private final Map<String, String> pins = new ConcurrentHashMap<>();

    public static String normalize(String endpoint) {
        if (endpoint == null || endpoint.isBlank()) {
            return "";
        }
        Peer.HostPort hp = Peer.parseHostPort(endpoint, Peer.DEFAULT_TCP_PORT);
        return hp.toEndpointString().toLowerCase(Locale.ROOT);
    }

    public void remember(String endpoint, String pin) {
        String key = normalize(endpoint);
        if (key.isEmpty() || pin == null || pin.isBlank()) {
            return;
        }
        pins.put(key, pin.trim());
    }

    public Optional<String> find(String endpoint) {
        String key = normalize(endpoint);
        return key.isEmpty() ? Optional.empty() : Optional.ofNullable(pins.get(key));
    }

    /** PIN riêng của thiết bị nếu đã lưu, ngược lại dùng PIN mặc định ({@code fallback}). */
    public String resolve(String endpoint, String fallback) {
        return find(endpoint).orElse(fallback == null ? "" : fallback.trim());
    }

    public void forget(String endpoint) {
        String key = normalize(endpoint);
        if (!key.isEmpty()) {
            pins.remove(key);
        }
    }
}
