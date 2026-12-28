package io.fginc.legio.examples.serial;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.spi.TypeSerializer;
import io.fginc.legio.spi.ValueReader;
import io.fginc.legio.spi.ValueWriter;
import java.io.Serializable;
import java.util.Map;
import java.util.Objects;
import java.util.function.UnaryOperator;

/**
 * How values are written. Records and enums take a compact form with no code and no Java
 * serialization; any other class gets one with a {@link TypeSerializer}; a registered record can
 * change between two versions of an application, which then still read each other's values.
 *
 * <p>Here two nodes play two versions of one application: "v1" knows {@link CustomerV1}, "v2"
 * {@link CustomerV2}, both registered under type id 100. v2 dropped the city and added an email.
 *
 * <p>What you should see: v2 reading v1's customer (no email yet, the city ignored), v1 reading v2's
 * customer (no city), the {@code Money} of the custom serializer intact, an unregistered record
 * working too, and a plain {@code Serializable} class refused because Java serialization is off.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=serializers}.
 */
public final class SerializerDemo {

    /** Type ids: from {@link TypeSerializer#FIRST_APPLICATION_ID}, stable forever, the same on every JVM. */
    private static final int CUSTOMER_ID = 100;

    private static final int TIER_ID = 101;
    private static final int MONEY_ID = 102;

    /** Version 1 of the application's customer. */
    record CustomerV1(String name, String city, Tier tier, Money balance) {}

    /** Version 2: {@code city} removed, {@code email} added, components reordered. */
    record CustomerV2(String name, String email, Money balance, Tier tier) {}

    /** Enums are written by constant name: adding or reordering constants is safe. */
    enum Tier {
        BRONZE,
        SILVER,
        GOLD
    }

    /** Not a record: an ordinary class, written by {@link MoneySerializer}. */
    static final class Money {
        private final long cents;
        private final String currency;

        Money(long cents, String currency) {
            this.cents = cents;
            this.currency = Objects.requireNonNull(currency);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Money m && m.cents == cents && m.currency.equals(currency);
        }

        @Override
        public int hashCode() {
            return Long.hashCode(cents) * 31 + currency.hashCode();
        }

        @Override
        public String toString() {
            return String.format("%d.%02d %s", cents / 100, Math.abs(cents % 100), currency);
        }
    }

    /** Writes a {@link Money} as two fields; read back in the same order. Registered on every node. */
    static final class MoneySerializer implements TypeSerializer<Money> {
        @Override
        public int typeId() {
            return MONEY_ID;
        }

        @Override
        public Class<Money> type() {
            return Money.class;
        }

        @Override
        public void write(Money value, ValueWriter out) {
            out.writeLong(value.cents); // variable length: small amounts take few bytes
            out.writeString(value.currency);
        }

        @Override
        public Money read(ValueReader in) {
            return new Money(in.readLong(), in.readString());
        }
    }

    /** A plain Serializable class with no compact form: refused when Java serialization is off. */
    static final class LegacyNote implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    /** Not registered: still compact, written with its class name instead of an id. */
    record Point(int x, int y) {}

    private SerializerDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("serializers");
    }

    public static void run(DemoOutput out) throws Exception {
        // What both versions share: the enum, the custom serializer, and Java serialization off.
        UnaryOperator<LegioConfig.Builder> common = config -> config.registerType(Tier.class, TIER_ID)
                .typeSerializer(new MoneySerializer())
                .javaSerialization(false);
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode v1 = cluster.start(0, config -> common.apply(config).registerType(CustomerV1.class, CUSTOMER_ID));
            LegioNode v2 = cluster.start(1, config -> common.apply(config).registerType(CustomerV2.class, CUSTOMER_ID));
            cluster.awaitMembers(2, v1, v2);
            Map<String, Object> customersOnV1 = v1.memberMap("customers");
            Map<String, Object> customersOnV2 = v2.memberMap("customers");

            out.step("v1 writes a customer, v2 reads it as its own version");
            CustomerV1 claire = new CustomerV1("Claire", "Lyon", Tier.GOLD, new Money(125_050, "EUR"));
            customersOnV1.put("c-1", claire);
            Object readByV2 = customersOnV2.get("c-1");
            out.println("v1 wrote: " + claire);
            out.println("v2 reads: " + readByV2 + "   (email added since: null; city removed: ignored)");
            Expect.that(
                    readByV2.equals(new CustomerV2("Claire", null, new Money(125_050, "EUR"), Tier.GOLD)),
                    "v2 reads v1's customer by component name");

            out.step("v2 writes a customer, v1 reads it");
            CustomerV2 marc = new CustomerV2("Marc", "marc@example.org", new Money(-990, "EUR"), Tier.SILVER);
            customersOnV2.put("c-2", marc);
            Object readByV1 = customersOnV1.get("c-2");
            out.println("v2 wrote: " + marc);
            out.println("v1 reads: " + readByV1 + "   (city unknown to v2: null)");
            Expect.that(
                    readByV1.equals(new CustomerV1("Marc", null, Tier.SILVER, new Money(-990, "EUR"))),
                    "v1 reads v2's customer by component name");

            out.step("a record without registration: compact too, with its class name in the bytes");
            v1.memberMap("points").put("origin", new Point(0, 0));
            Object point = v2.memberMap("points").get("origin");
            out.println("v2 reads: " + point);
            Expect.that(new Point(0, 0).equals(point), "an unregistered record travels");

            out.step("javaSerialization(false): a plain Serializable class is refused");
            try {
                customersOnV1.put("note", new LegacyNote());
                Expect.that(false, "writing a LegacyNote fails");
            } catch (LegioException refused) {
                out.println("put refused: " + refused.getMessage());
            }
        }
    }
}
