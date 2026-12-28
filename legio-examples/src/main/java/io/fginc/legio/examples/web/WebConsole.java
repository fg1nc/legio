package io.fginc.legio.examples.web;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.server.HttpApi;
import io.fginc.legio.spi.KeyProvider;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * The web console every node serves on its HTTP port: open any node and see the whole cluster
 * (members and their SWIM state, the 271 partitions, maps and their entries, file trees).
 *
 * <p>Three nodes: {@code app} plays the application (it holds the keys of the encrypted map
 * {@code cards}) and writes; {@code data-1} and {@code data-2} only store, like {@code legio-server}
 * nodes. {@code data-1} and {@code data-2} serve the console with {@link HttpApi#local}; each publishes
 * its console's URL to the cluster, so each console links to the other. The console shows values from
 * their stored form, without the application's classes, and shows the values of {@code cards} as
 * encrypted: the data nodes do not hold the keys.
 *
 * <p>What you should see: the console's address, the other console's URL as data-1 knows it, the
 * maps the JSON API lists, an order rendered as text, and {@code cards} reported encrypted. To look at the console in a browser, keep it open for a
 * while: {@code ./gradlew demo -Pdemo=web-console -Pserve=600} (seconds).
 */
public final class WebConsole {

    /** System property: seconds to keep serving the console after the checks; 0 by default. */
    public static final String SERVE_PROPERTY = "legio.examples.serve";

    /** An order of the shop; {@code data-1} renders it without loading this class. */
    record Order(String id, String customer, String city, BigDecimal amount, LocalDate date, List<Line> lines) {}

    record Line(String sku, int quantity) {}

    private static final String[] FIRST = {
        "Léa", "Hugo", "Chloé", "Nina", "Vincent", "Inès", "Malik", "Zoé", "Arthur", "Camille", "Yanis", "Manon",
        "Jules", "Sarah", "Noah", "Louise", "Adam", "Jade", "Rayan", "Alice"
    };
    private static final String[] LAST = {
        "Marchand",
        "Fournier",
        "Garnier",
        "Lambert",
        "Rousseau",
        "Faure",
        "Bonnet",
        "Mercier",
        "Lefèvre",
        "Chevalier",
        "Robin",
        "Gauthier",
        "Perrin",
        "Morel",
        "Girard",
        "André",
        "Blanc"
    };
    /** Cities weighted roughly by population: Paris comes up far more often than Brest. */
    private static final String[] CITIES = {
        "Paris",
        "Paris",
        "Paris",
        "Paris",
        "Marseille",
        "Marseille",
        "Lyon",
        "Lyon",
        "Toulouse",
        "Nice",
        "Nantes",
        "Montpellier",
        "Strasbourg",
        "Bordeaux",
        "Lille",
        "Rennes",
        "Reims",
        "Toulon",
        "Grenoble",
        "Dijon",
        "Angers",
        "Brest"
    };

    private WebConsole() {}

    public static void main(String[] args) throws Exception {
        Demos.main("web-console");
    }

    public static void run(DemoOutput out) throws Exception {
        SecureRandom random = new SecureRandom();
        KeyProvider keys = KeyProvider.builder()
                .key("k1", randomKey(random))
                .current("k1")
                .hmacKey(randomKey(random))
                .build();
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode app = cluster.start(
                    0,
                    c -> c.keyProvider(keys)
                            .map("cards", MapConfig.builder().encrypted(true).build()));
            LegioNode data1 = cluster.start(1);
            LegioNode data2 = cluster.start(2);
            cluster.awaitMembers(3, app, data1, data2);

            out.step("the application writes orders, sessions, stock, encrypted cards and files");
            fill(app);

            out.step("data-1 and data-2 serve the console, each links to the other");
            try (HttpApi api = HttpApi.local(data1);
                    HttpApi other = HttpApi.local(data2)) {
                String base = "http://127.0.0.1:" + api.port();
                out.println("Web console: " + base + "/ (data-2: " + other.url() + ")");
                String page = get(base + "/");
                Expect.that(page.contains("<title>Legio Observatory</title>"), "the node serves the console page");

                Await.until(
                        "data-1 learns the URL of data-2's console",
                        () -> data1.info().members().stream()
                                .anyMatch(m -> other.url().equals(m.attributes().get(HttpApi.URL_ATTRIBUTE))));
                String info = get(base + "/info");
                Expect.that(
                        info.contains("\"attributes\":{\"http.url\":\"" + other.url() + "\"}"),
                        "data-1's /info gives the URL of data-2's console");

                String maps = get(base + "/api/maps");
                out.println("GET /api/maps -> " + maps.strip());
                Expect.that(maps.contains("\"name\":\"orders\",\"entries\":640"), "the 640 orders are listed");

                String first = get(base + "/api/maps/orders/entries?limit=1");
                out.println("First order, as data-1 shows it: " + first.strip());
                Expect.that(first.contains("\"value\":\"WebConsole.Order[id="), "an order is rendered as text");

                String cards = get(base + "/api/maps/cards/entries?limit=1");
                out.println("cards on data-1: " + cards.strip());
                Expect.that(
                        // a card number has a space; the hexadecimal HMAC of a key never does
                        cards.contains("\"encrypted\":true") && !cards.contains("4970 ") && !cards.contains("client-"),
                        "data-1, without the keys, shows cards as encrypted and nothing in clear");

                long serve = Long.getLong(SERVE_PROPERTY, 0);
                if (serve > 0) {
                    out.println("Serving the console for " + serve + " s: open " + base + "/");
                    Thread.sleep(Duration.ofSeconds(serve));
                }
            }
        }
    }

    private static void fill(LegioNode app) throws IOException {
        Random random = new Random(103);
        LegioMap<String, Order> orders = app.memberMap("orders");
        for (int i = 1; i <= 640; i++) {
            List<Line> lines = new ArrayList<>();
            for (int l = 0, n = 1 + random.nextInt(4); l < n; l++) {
                lines.add(new Line("SKU-" + (1000 + random.nextInt(9000)), 1 + random.nextInt(6)));
            }
            String id = String.format("ORD-%05d", 10_000 + i * 7 + random.nextInt(7));
            orders.put(
                    id,
                    new Order(
                            id,
                            FIRST[random.nextInt(FIRST.length)] + " " + LAST[random.nextInt(LAST.length)],
                            CITIES[random.nextInt(CITIES.length)],
                            BigDecimal.valueOf(500 + random.nextInt(250_000), 2),
                            LocalDate.of(2026, 1, 1).plusDays(random.nextInt(354)),
                            lines));
        }
        LegioMap<String, String> sessions = app.memberMap("sessions");
        for (int i = 0; i < 37; i++) {
            sessions.put(
                    "session-" + Long.toHexString(random.nextLong()),
                    "user-" + random.nextInt(500),
                    Duration.ofMinutes(30));
        }
        LegioMap<Long, Integer> stock = app.memberMap("stock");
        for (int i = 0; i < 90; i++) {
            stock.put(1000L + random.nextInt(9000), random.nextInt(400));
        }
        LegioMap<String, String> cards = app.memberMap("cards");
        for (int i = 0; i < 25; i++) {
            cards.put("client-" + (100 + random.nextInt(900)), "4970 " + (1000 + random.nextInt(9000)) + " **** ****");
        }
        LegioFiles docs = LegioFiles.on(app, "docs");
        docs.createDirectories("rapports/2026");
        docs.createDirectories("contrats");
        for (String month : List.of("janvier", "février", "mars", "avril")) {
            byte[] report = new byte[20_000 + random.nextInt(400_000)];
            random.nextBytes(report);
            docs.write("rapports/2026/ventes-" + month + ".pdf", new ByteArrayInputStream(report));
        }
        docs.write("contrats/fournisseur-lyon.txt", text("Contrat cadre, renouvelé chaque année en mars.\n"));
        docs.write("LISEZ-MOI.txt", text("Rapports mensuels et contrats de la boutique.\n"));
    }

    private static ByteArrayInputStream text(String s) {
        return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] randomKey(SecureRandom random) {
        byte[] key = new byte[32];
        random.nextBytes(key);
        return key;
    }

    private static String get(String url) throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> response =
                    client.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
            Expect.that(response.statusCode() == 200, "GET " + url + " answers 200");
            return response.body();
        }
    }
}
