package io.fginc.legio.console;

import io.fginc.legio.dataset.jdbc.JdbcConnector;
import io.fginc.legio.dataset.jdbc.JdbcSource;
import io.fginc.legio.sql.SqlType;
import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

/**
 * The tables that SQL Studio finds in the databases of the properties file of {@code --sql-databases}:
 *
 * <pre>
 * database.shop.url=jdbc:postgresql://db/shop
 * database.shop.user=reader
 * database.shop.password-variable=SHOP_PASSWORD
 * </pre>
 *
 * <p>Each database lists its own tables and views. The file holds no password: each member that reads a table takes it
 * from its own environment variable. A page only ever sees the names of the tables and of the databases.
 */
final class JdbcTables {

    static final JdbcTables NONE = new JdbcTables(Map.of());

    static final String VARIABLE = "LEGIO_SQL_DATABASES";

    /** Starts the location of a table; its database, its schema if any and its name follow, with dots between. */
    static final String SCHEME = "jdbc:";

    /** The most tables listed for one database. */
    static final int MAX_TABLES = 1000;

    /** How long the databases have to list their tables. */
    private static final Duration WAIT = Duration.ofSeconds(5);

    private static final String[] TYPES = {
        "TABLE", "BASE TABLE", "VIEW", "MATERIALIZED VIEW", "PARTITIONED TABLE", "FOREIGN TABLE"
    };

    private static final Set<String> SYSTEM = Set.of("information_schema", "pg_catalog", "sys");

    /** Credentials in a URL would travel with every job, and drivers show the URL in their errors. */
    private static final Pattern CREDENTIALS =
            Pattern.compile("(?i)(password|passwd|pwd|secret|token)\\w*\\s*=|//[^/?;]*@|:[^/:@]+/[^/@]+@");

    /** A table, or a view. The source reads all of it. */
    record Table(String database, String name, String location, JdbcSource source) {}

    /**
     * What a database answered.
     *
     * @param complete false when it has more than {@link #MAX_TABLES}
     * @param error why it did not answer, for the user, or null
     */
    record Listing(List<Table> tables, boolean complete, String error) {}

    private final Map<String, JdbcConnector> databases;
    /** The last answer of each database. */
    private final Map<String, Listing> known = new ConcurrentHashMap<>();
    /** The last question to each database: a slow one is never asked twice at once. */
    private final Map<String, FutureTask<Listing>> asked = new HashMap<>();

    private JdbcTables(Map<String, JdbcConnector> databases) {
        this.databases = databases;
    }

    /** The databases of the file that {@value #VARIABLE} names, none without it. They are not asked yet. */
    static JdbcTables of(Map<String, String> env) {
        String file = env.get(VARIABLE);
        return file == null || file.isBlank() ? NONE : read(Path.of(file.strip()));
    }

    /** @throws IllegalArgumentException on a wrong file; the message names the key, never its value */
    static JdbcTables read(Path file) {
        Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(file)) {
            properties.load(reader);
        } catch (IOException | IllegalArgumentException e) {
            throw new IllegalArgumentException(VARIABLE + ": cannot read " + file, e);
        }
        Map<String, Map<String, String>> databases = new TreeMap<>();
        for (String key : new TreeSet<>(properties.stringPropertyNames())) {
            String value = properties.getProperty(key).strip();
            if (value.isEmpty()) throw wrong(key, "has no value");
            String[] parts = key.split("\\.", 3);
            if (parts.length == 3
                    && parts[0].equals("database")
                    && List.of("url", "user", "password-variable").contains(parts[2])) {
                databases.computeIfAbsent(parts[1], d -> new TreeMap<>()).put(parts[2], value);
            } else {
                throw wrong(key, "is unknown: expected database.<name>.url, .user or .password-variable");
            }
        }
        Map<String, JdbcConnector> connectors = new TreeMap<>();
        databases.forEach((name, settings) -> connectors.put(name, connector("database." + name, settings)));
        return new JdbcTables(connectors);
    }

    private static JdbcConnector connector(String key, Map<String, String> settings) {
        String url = settings.get("url");
        if (url == null) throw wrong(key + ".url", "is missing");
        if (CREDENTIALS.matcher(url).find()) {
            throw wrong(key + ".url", "holds credentials: use .user and .password-variable");
        }
        String user = settings.get("user");
        String variable = settings.get("password-variable");
        if ((user == null) != (variable == null)) throw wrong(key, "needs both .user and .password-variable, or none");
        return user == null ? JdbcConnector.url(url) : JdbcConnector.url(url, user, variable);
    }

    private static IllegalArgumentException wrong(String key, String why) {
        return new IllegalArgumentException(VARIABLE + ": " + key + " " + why);
    }

    /** Asks every database for its tables, at once. One that is late is an error here; its answer serves later calls. */
    List<Listing> refresh() {
        Map<String, FutureTask<Listing>> questions = new TreeMap<>();
        synchronized (asked) {
            databases.forEach((name, connector) -> {
                FutureTask<Listing> question = asked.get(name);
                if (question == null || question.isDone()) {
                    question = new FutureTask<>(() -> {
                        Listing listing = list(name, connector);
                        known.put(name, listing);
                        return listing;
                    });
                    asked.put(name, question);
                    Thread.ofVirtual().name("legio-console-tables").start(question);
                }
                questions.put(name, question);
            });
        }
        long deadline = System.nanoTime() + WAIT.toNanos();
        List<Listing> listings = new ArrayList<>();
        questions.forEach((name, question) -> listings.add(answer(name, question, deadline)));
        return listings;
    }

    private Listing answer(String database, FutureTask<Listing> question, long deadline) {
        String why;
        try {
            return question.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            why = "no answer after " + WAIT.toSeconds() + " s";
        } catch (ExecutionException e) {
            why = String.valueOf(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            why = "interrupted";
        }
        Listing late = new Listing(List.of(), true, "Cannot ask database " + database + ": " + why);
        known.putIfAbsent(database, late);
        return late;
    }

    /** The last answers; asks the databases when one never had to answer. */
    List<Listing> known() {
        return known.size() < databases.size() ? refresh() : List.copyOf(known.values());
    }

    /** The table at a location, null when no database has it. Only tables that a database listed can be read. */
    Table table(String location) {
        Table table = in(known(), location);
        return table == null ? in(refresh(), location) : table;
    }

    private static Table in(List<Listing> listings, String location) {
        return listings.stream()
                .flatMap(l -> l.tables().stream())
                .filter(t -> t.location().equals(location))
                .findFirst()
                .orElse(null);
    }

    private static Listing list(String database, JdbcConnector connector) {
        try (Connection connection = connector.connect()) {
            DatabaseMetaData meta = connection.getMetaData();
            String quote = meta.getIdentifierQuoteString();
            List<Table> tables = new ArrayList<>();
            // MySQL's databases are catalogs: only the one of the URL.
            try (var rows = meta.getTables(connection.getCatalog(), null, "%", TYPES)) {
                while (rows.next()) {
                    String schema = rows.getString("TABLE_SCHEM");
                    if (schema != null && SYSTEM.contains(schema.toLowerCase(Locale.ROOT))) continue;
                    if (tables.size() == MAX_TABLES) return new Listing(tables, false, null);
                    String name = rows.getString("TABLE_NAME");
                    boolean qualified = schema != null && !schema.isEmpty();
                    String relation = (qualified ? quoted(schema, quote) + "." : "") + quoted(name, quote);
                    tables.add(new Table(
                            database,
                            name,
                            SCHEME + database + "." + (qualified ? schema + "." : "") + name,
                            JdbcSource.query(connector, "SELECT * FROM " + relation)));
                }
            }
            return new Listing(tables, true, null);
        } catch (SQLException e) {
            return new Listing(List.of(), true, failure(database, e));
        }
    }

    /** A name as the database gave it, whatever its case and characters. A quote of " " means that it has none. */
    private static String quoted(String name, String quote) {
        return quote == null || quote.isBlank() ? name : quote + name.replace(quote, quote + quote) + quote;
    }

    private static String failure(String database, SQLException e) {
        return "Cannot ask database " + database + ": "
                + (missingDriver(e) ? "the console has no JDBC driver for it" : e.getMessage());
    }

    /**
     * The columns of a table, which its database describes without reading a row.
     *
     * @throws IllegalArgumentException when the database cannot be asked, with a message for the user
     */
    static List<ParquetTables.Column> columns(Table table) {
        JdbcSource source = table.source();
        try (Connection connection = source.connector().connect();
                var none = connection.prepareStatement(source.relation() + " WHERE 1 = 0");
                var rows = none.executeQuery()) {
            ResultSetMetaData meta = rows.getMetaData();
            List<ParquetTables.Column> columns = new ArrayList<>();
            for (int i = 1; i <= meta.getColumnCount(); i++) {
                columns.add(new ParquetTables.Column(meta.getColumnLabel(i), type(meta, i), meta.getColumnTypeName(i)));
            }
            return columns;
        } catch (SQLException e) {
            throw new IllegalArgumentException(failure(table.database(), e), e);
        }
    }

    /** As {@link java.sql.DriverManager} says it; another member's failure comes with its class name before it. */
    static boolean missingDriver(Throwable e) {
        return String.valueOf(e.getMessage()).contains("No suitable driver");
    }

    /** From the class the driver gives values: the SQL type alone does not tell it. */
    private static SqlType type(ResultSetMetaData meta, int column) throws SQLException {
        return switch (meta.getColumnClassName(column)) {
            case "java.lang.Boolean" -> SqlType.BOOLEAN;
            case "java.lang.Byte", "java.lang.Short", "java.lang.Integer" -> SqlType.INTEGER;
            case "java.lang.Long" -> SqlType.BIGINT;
            case "java.lang.Float", "java.lang.Double" -> SqlType.DOUBLE;
            case "java.sql.Date", "java.time.LocalDate" ->
                // MySQL gives its YEAR as a date.
                meta.getColumnType(column) == Types.DATE && !"YEAR".equalsIgnoreCase(meta.getColumnTypeName(column))
                        ? SqlType.DATE
                        : null;
            case "java.lang.String" ->
                switch (meta.getColumnType(column)) {
                    case Types.CHAR,
                            Types.VARCHAR,
                            Types.LONGVARCHAR,
                            Types.NCHAR,
                            Types.NVARCHAR,
                            Types.LONGNVARCHAR -> SqlType.VARCHAR;
                    default -> null;
                };
            case "java.math.BigDecimal" -> {
                int precision = meta.getPrecision(column);
                int scale = meta.getScale(column);
                yield precision < 1 || precision > SqlType.MAX_PRECISION || scale < 0 || scale > precision
                        ? null
                        : SqlType.decimal(precision, scale);
            }
            case null, default -> null;
        };
    }
}
