package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CpMonitorWebTest {
    @Test
    void liteConsoleSeesAcquisitionAndReleaseOnTheLeader(@TempDir Path temp) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        int[] ports = TestPorts.free(4);
        var cluster = "cp-web-" + UUID.randomUUID();
        try (var a = start(cluster, ports, 0);
                var b = start(cluster, ports, 1);
                var c = start(cluster, ports, 2);
                var lite = start(cluster, ports, 3);
                var browser = HeadlessBrowser.start(executable.get(), temp.resolve("profile"))) {
            var lock = a.cp().lock("<b>inventory</b>");
            lock.lock();
            try (var console = WebConsole.start(lite, new InetSocketAddress("127.0.0.1", 0), () -> {})) {
                browser.navigate(console.url());
                browser.eval("document.querySelector('a[href=\"#members\"]').click()");
                browser.await("!!document.querySelector('.tabs a[href=\"#cp\"]')", "true"::equals);
                browser.eval("document.querySelector('.tabs a[href=\"#cp\"]').click()");
                browser.await(
                        "document.querySelector('.cp-monitor')?.innerText.includes('<b>inventory</b>')",
                        "true"::equals);
                assertEquals(
                        "3",
                        browser.eval(
                                "document.querySelectorAll('table[aria-label=\"Votants · cp-structures\"] tbody tr').length"));
                assertEquals("false", browser.eval("!!document.querySelector('.cp-monitor td b')"));
                for (LegioNode voter : java.util.List.of(a, b, c)) {
                    String address = "127.0.0.1:" + voter.localMember().port();
                    assertEquals(
                            "true",
                            browser.eval(
                                    "document.querySelector('.cp-monitor').innerText.includes('" + address + "')"));
                }
                lock.unlock();
                browser.await(
                        "document.querySelector('.cp-monitor')?.innerText.includes('Aucun verrou détenu')",
                        "true"::equals);
            }
        }
    }

    private static LegioNode start(String cluster, int[] ports, int index) {
        var builder = LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .liteMember(index == 3)
                .cpMemberCount(index == 3 ? 0 : 3)
                .operationTimeout(Duration.ofSeconds(20))
                .banner(false)
                .multicast(false);
        for (int port : ports) builder.seeds("127.0.0.1:" + port);
        return LegioNode.start(builder.build());
    }
}
