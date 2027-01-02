[Legio guides](../README.md) / Map · [Français](getting-started-map.fr.md)

<!-- Keep in sync with getting-started-map.fr.md. -->

# Getting started with a distributed map

Member A receives an order. Member B reads it and ships it. Check that A sees the change and that a second attempt to create the order preserves the original.

## 1. Run the demo

With a JDK 25, open a terminal at the root of the [Legio repository](https://github.com/fg1nc/legio). On Windows, use `gradlew.bat` in place of `./gradlew`. The demo starts two local members in one JVM and closes them when it finishes. You can run it without Docker.

```bash
./gradlew demo -Pdemo=map
```

Look for `node 2 reads A-42`, then `node 1 reads status SHIPPED`. Both members also increment four counters. Expect a total of 400, with 200 increments per member.

## 2. Share a map in Java

The name `orders` identifies the same map on both members. `memberMap` gives you a local view of that distributed map. To try the operations one by one, prepare the libraries and a working directory in a macOS or Linux terminal.

```bash
./gradlew :legio-examples:installDist
cp_legio="$PWD/legio-examples/build/install/legio-demo/lib/*"
cd "$(mktemp -d)"
```

Save this as `SharedMap.java` in that directory. The program uses `DemoCluster`, a helper from the Legio examples that selects two free ports on `127.0.0.1`.

```java
import io.fginc.legio.examples.DemoCluster;
import java.util.Map;

public class SharedMap {
    public static void main(String[] args) {
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);

            Map<String, String> first = a.memberMap("orders");
            Map<String, String> second = b.memberMap("orders");
            first.put("A-42", "OPEN");
            System.out.println(second.get("A-42"));
            second.putIfAbsent("A-42", "CANCELLED");
            System.out.println(first.get("A-42"));
            second.replace("A-42", "OPEN", "SHIPPED");
            System.out.println(first.get("A-42"));
        }
    }
}
```

Compile and run the program in the same terminal.

```bash
javac -cp "$cp_legio" SharedMap.java
java -Dlogback.configurationFile=legio-examples-logback.xml -cp ".:$cp_legio" SharedMap
```

Expected output

```text
OPEN
OPEN
SHIPPED
```

## 3. Check the operations

1. A stores `OPEN` under key `A-42`. B reads that value with `get`.
2. B tries `putIfAbsent`. The key already exists, so A still reads `OPEN`.
3. B asks to replace `OPEN` with `SHIPPED`. The comparison and update are atomic for this key. A reads `SHIPPED`.

**Try it.** In `replace`, change the expected value from `OPEN` to `CANCELLED`. Compile and run again. The last line becomes `OPEN` because the expected state does not match.

[Demo source](../../legio-examples/src/main/java/io/fginc/legio/examples/map/MapDemo.java) · [Choose a consistency level](data.md) · [Estimate π](getting-started-compute.md)
