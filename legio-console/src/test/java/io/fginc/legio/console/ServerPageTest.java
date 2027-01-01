package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.server.HttpApi;
import java.nio.file.Path;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The page of {@code legio-server} in a headless browser: what it asks for only when it shows it. */
class ServerPageTest {

    @Test
    void namesOfTheMapsAreReadWhenTheSearchOrTheKeyFollowerOpens(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent());
        try (var node = LegioNode.start(LegioConfig.builder()
                        .clusterName("server-page-" + System.nanoTime())
                        .port(TestPorts.free(1)[0])
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var server = HttpApi.local(node);
                var browser = HeadlessBrowser.start(executable.get(), dir.resolve("profile"))) {
            node.memberMap("orders").put("k", "v");
            String url = "http://127.0.0.1:" + server.port() + "/";
            browser.navigate(url);
            browser.await("document.querySelector('.overview .kpis') !== null", "true"::equals);
            assertEquals("0", browser.eval("state.info.maps.length"));
            assertEquals("271", browser.eval("state.info.partitions.length"));

            browser.eval("document.querySelector('#find').click()");
            browser.eval("""
                    (() => { const q = document.querySelector('#finder input');
                      q.value = 'orders'; q.dispatchEvent(new Event('input')); })()
                    """);
            browser.await("document.querySelector('#matches').innerText", "Map orders"::equals);
            browser.eval("document.querySelector('#matches a').click()");
            browser.await("location.hash", "#maps/orders"::equals);

            // A page opened on the key follower, then one that comes to it.
            browser.navigate(url + "?follower#flux");
            browser.await("document.querySelector('#flow-maps option')?.value ?? ''", "orders"::equals);
            node.memberMap("customers").put("k", "v");
            browser.eval("location.hash = '#cluster'");
            browser.await("clusterTotals(state.info).entries", "2"::equals);
            browser.eval("location.hash = '#flux'");
            browser.await("document.querySelectorAll('#flow-maps option').length", "2"::equals);

            // Rates are counted from the collection, not from the answer.
            assertEquals("true", browser.eval("""
                            (() => { observatory.record({ ...state.info, ageMillis: 1000 });
                              const age = performance.now() - partitionSample.now;
                              return age >= 1000 && age < 1500; })()
                            """));
        }
    }
}
