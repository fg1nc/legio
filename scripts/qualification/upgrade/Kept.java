import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * What the disks of a server keep, seen by a client. Arguments: server URLs, {@code write} or
 * {@code read}. Both print the same lines when nothing is lost.
 */
final class Kept {
    private Kept() {}

    public static void main(String[] args) throws Exception {
        var servers = Stream.of(args[0].split(",")).map(URI::create).toList();
        try (var client = Nuntius.connect(servers, System.getenv("TOKEN"));
                var session = client.openSession(Duration.ofSeconds(30))) {
            var orders = client.map("orders");
            if (args[1].equals("write")) {
                var entries = new TreeMap<String, String>();
                for (int i = 0; i < 64; i++) entries.put("kept-" + i, "é " + i);
                orders.putAll(entries);
                orders.put("kept-lasting", "a day", Duration.ofDays(1));
                session.set("kept", 42);
                session.initSemaphore("kept", 3);
                session.mapPut("kept", "k", "v");
            }
            var found = new TreeMap<String, String>();
            String cursor = null;
            do {
                var page = orders.page(cursor, 64);
                for (Map.Entry<String, String> entry : page.items())
                    if (entry.getKey().startsWith("kept-")) found.put(entry.getKey(), entry.getValue());
                cursor = page.next();
            } while (cursor != null);
            System.out.println("@@entries\t" + found.size() + " " + found.hashCode());
            System.out.println("@@CP long\t" + session.get("kept"));
            System.out.println("@@CP semaphore\t" + session.availablePermits("kept"));
            System.out.println("@@CP map\t" + session.mapGet("kept", "k"));
        }
        System.out.println("@@");
    }
}
