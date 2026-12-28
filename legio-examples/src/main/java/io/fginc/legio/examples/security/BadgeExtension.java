package io.fginc.legio.examples.security;

import io.fginc.legio.server.spi.Access;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.AuditSink;
import io.fginc.legio.server.spi.ServerExtension;
import io.fginc.legio.server.spi.SignIn;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Une extension de {@code legio-server} à recopier pour écrire la vôtre. Elle reconnaît les porteurs
 * d’un badge et écrit l’audit d’administration dans un fichier.
 *
 * <p>Le serveur la trouve grâce au fichier {@code META-INF/services/io.fginc.legio.server.spi.ServerExtension$Provider}
 * et ne la démarre que si {@code LEGIO_EXTENSIONS} contient {@code badges}. Elle lit deux variables :
 * {@code BADGES}, par exemple {@code alice=badge-de-demo-1,chef*=badge-de-demo-2} où l’étoile désigne un
 * administrateur, et {@code BADGES_AUDIT}, le fichier d’audit.
 */
public final class BadgeExtension implements ServerExtension.Provider {

    @Override
    public String name() {
        return "badges";
    }

    @Override
    public int contract() {
        return ServerExtension.CONTRACT;
    }

    /** Un mauvais réglage lève une exception : le membre démarre quand même, sans cette extension. */
    @Override
    public ServerExtension start(Map<String, String> environment) {
        Map<String, Holder> holders = holders(environment.getOrDefault("BADGES", ""));
        Path audit = Path.of(environment.getOrDefault("BADGES_AUDIT", "badges-audit.log"));
        return new ServerExtension() {
            @Override
            public Optional<SignIn> signIn() {
                // Une carte en mémoire : la réponse est immédiate, à chaque requête.
                return Optional.of(request -> request.header("Authorization")
                        .filter(value -> value.startsWith("Badge "))
                        .map(value -> holders.get(value.substring("Badge ".length()))));
            }

            @Override
            public Optional<AuditSink> audit() {
                return Optional.of(action -> append(audit, action));
            }
        };
    }

    private static Map<String, Holder> holders(String setting) {
        var holders = new HashMap<String, Holder>();
        for (String entry : setting.split(",")) {
            String[] parts = entry.split("=", 2);
            // Le message ne cite pas la valeur : elle contient un badge.
            if (parts.length != 2 || parts[1].length() < 8) {
                throw new IllegalArgumentException("BADGES : attendu nom=badge, avec 8 caractères au moins par badge");
            }
            boolean administrator = parts[0].endsWith("*");
            String name = administrator ? parts[0].substring(0, parts[0].length() - 1) : parts[0];
            holders.put(parts[1], new Holder(name, administrator));
        }
        return holders;
    }

    /** Un porteur lit la map {@code prix}. Un administrateur a tous les droits. */
    private record Holder(String name, boolean operator) implements Access {
        @Override
        public boolean map(String map, boolean write) {
            return map.equals("prix") && !write;
        }
    }

    private static synchronized void append(Path file, AdminAction action) {
        String line = action.time() + " " + action.actor() + " " + action.action() + " " + action.result() + "\n";
        try {
            Files.writeString(file, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
