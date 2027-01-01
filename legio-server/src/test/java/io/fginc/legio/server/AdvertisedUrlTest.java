package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import org.junit.jupiter.api.Test;

class AdvertisedUrlTest {

    private static final InetSocketAddress ALL_INTERFACES = new InetSocketAddress(8081);

    @Test
    void anApiBoundToAllInterfacesIsReachedAtTheMembersAddress() {
        assertEquals("http://10.0.0.11:8081/", AdvertisedUrl.of(null, "http", ALL_INTERFACES, "10.0.0.11"));
        assertEquals("http://[fd00::11]:8081/", AdvertisedUrl.of(" ", "http", ALL_INTERFACES, "fd00::11"));
    }

    @Test
    void anApiBoundToOneAddressIsReachedThere() {
        assertEquals(
                "https://10.0.0.11:8443/", AdvertisedUrl.of(null, "https", new InetSocketAddress(8443), "10.0.0.11"));
        assertEquals(
                "http://127.0.0.1:41234/",
                AdvertisedUrl.of(null, "http", new InetSocketAddress("127.0.0.1", 41234), "10.0.0.11"));
    }

    @Test
    void aLoopbackUrlIsOnlyForMembersOfThisMachine() {
        var local = new InetSocketAddress("127.0.0.1", 41234);
        assertTrue(AdvertisedUrl.reachable(null, local, "127.0.0.1"));
        assertTrue(AdvertisedUrl.reachable(null, local, "::1"));
        assertTrue(AdvertisedUrl.reachable(null, local, "localhost"));
        assertFalse(AdvertisedUrl.reachable(" ", local, "10.0.0.11"));
        assertFalse(AdvertisedUrl.reachable(null, local, "node-1.example"));
        assertTrue(AdvertisedUrl.reachable("https://legio.example", local, "10.0.0.11"));
        assertTrue(AdvertisedUrl.reachable(null, ALL_INTERFACES, "10.0.0.11"));
    }

    @Test
    void theOverrideGivesTheHostThePortOrTheWholeUrl() {
        assertEquals(
                "http://legio-0.legio:8081/", AdvertisedUrl.of("legio-0.legio", "http", ALL_INTERFACES, "10.0.0.11"));
        assertEquals("https://legio-0.legio:8081/", AdvertisedUrl.of("legio-0.legio", "https", ALL_INTERFACES, "x"));
        assertEquals("http://node.example:30080/", AdvertisedUrl.of("node.example:30080", "http", ALL_INTERFACES, "x"));
        assertEquals(
                "https://legio-0.example.com/",
                AdvertisedUrl.of("https://legio-0.example.com", "http", ALL_INTERFACES, "x"));
        assertEquals(
                "https://example.com/legio/0/",
                AdvertisedUrl.of("https://example.com/legio/0/", "http", ALL_INTERFACES, "x"));
    }

    @Test
    void aMalformedOverrideIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> AdvertisedUrl.of("ftp://x/", "http", ALL_INTERFACES, "x"));
        assertThrows(IllegalArgumentException.class, () -> AdvertisedUrl.of("host/path", "http", ALL_INTERFACES, "x"));
        assertThrows(IllegalArgumentException.class, () -> AdvertisedUrl.of("http://", "http", ALL_INTERFACES, "x"));
    }
}
