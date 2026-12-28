package io.fginc.legio.reports;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.List;

/// Private rendezvous between two processes of one OS account. The advertised endpoint is
/// only a lookup key. Never send a shared operator credential through this path.
public final class LocalMaintenance implements AutoCloseable {
    private final Path file;
    private final String secret;

    private LocalMaintenance(Path file, String secret) {
        this.file = file;
        this.secret = secret;
    }

    /// Only numeric loopback origins with an explicit port can be local targets.
    public static boolean loopback(String url) {
        return url != null
                && url.matches("http://(127[.]0[.]0[.]1|\\[::1\\]):[1-9][0-9]{0,4}/")
                && URI.create(url).getPort() <= 65535;
    }

    private static Path file(String cluster, String member, long generation, String url) {
        if (!loopback(url)) throw new IllegalArgumentException("Expected a loopback maintenance endpoint");
        try {
            var key = new Json()
                    .array()
                    .value(cluster)
                    .value(member)
                    .value(generation)
                    .value(url)
                    .end()
                    .toString();
            var hash = MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
            return Path.of(
                    System.getProperty("user.home"),
                    ".legio-maintenance",
                    HexFormat.of().formatHex(hash));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /// The owner of what this process creates. On Windows the home directory may belong to the administrators
    /// instead.
    private static UserPrincipal account(Path home) throws IOException {
        if (home.getFileSystem().supportedFileAttributeViews().contains("posix")) return Files.getOwner(home);
        var probe = Files.createTempFile("legio", null);
        try {
            return Files.getOwner(probe);
        } finally {
            Files.delete(probe);
        }
    }

    private static void reserve(Path path, UserPrincipal owner) throws IOException {
        var acl = Files.getFileAttributeView(path, AclFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        if (acl == null) throw new IOException("Private files are unavailable");
        acl.setAcl(List.of(AclEntry.newBuilder()
                .setType(AclEntryType.ALLOW)
                .setPrincipal(owner)
                .setPermissions(EnumSet.allOf(AclEntryPermission.class))
                .build()));
    }

    /// True for a directory of this account that its access list keeps this account out of, as Legio 1.2 left
    /// it.
    private static boolean lockedOut(Path path, UserPrincipal owner) throws IOException {
        if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
                || !owner.equals(Files.getOwner(path, LinkOption.NOFOLLOW_LINKS))) return false;
        var acl = Files.getFileAttributeView(path, AclFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        return acl != null
                && acl.getAcl().stream().noneMatch(entry -> entry.principal().equals(owner));
    }

    private static void protect(Path path, boolean directory, boolean create) throws IOException {
        var owner = account(path.getParent());
        var permissions = PosixFilePermissions.fromString(directory ? "rwx------" : "rw-------");
        boolean posix = path.getFileSystem().supportedFileAttributeViews().contains("posix");
        if (create) {
            try {
                var attrs = posix
                        ? new java.nio.file.attribute.FileAttribute<?>[] {
                            PosixFilePermissions.asFileAttribute(permissions)
                        }
                        : new java.nio.file.attribute.FileAttribute<?>[0];
                if (directory) Files.createDirectory(path, attrs);
                else Files.createFile(path, attrs);
                if (!posix) reserve(path, owner);
            } catch (FileAlreadyExistsException exists) {
                if (!directory) throw exists;
                if (!posix && lockedOut(path, owner)) reserve(path, owner);
            }
        }
        boolean safe = (directory
                        ? Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
                        : Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                && owner.equals(Files.getOwner(path, LinkOption.NOFOLLOW_LINKS));
        if (safe && posix) safe = permissions.equals(Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS));
        if (safe && !posix) {
            var acl = Files.getFileAttributeView(path, AclFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
            safe = acl != null
                    && acl.getAcl().stream()
                            .noneMatch(entry -> entry.type() == AclEntryType.ALLOW
                                    && !entry.principal().equals(owner));
        }
        if (!safe) throw new IOException("Maintenance requires private, owner-only files");
    }

    /// Publishes a new per-process credential only after checking directory and file permissions.
    public static LocalMaintenance open(String cluster, String member, long generation, String url) throws IOException {
        var path = file(cluster, member, generation, url);
        protect(path.getParent(), true, true);
        protect(path, false, true);
        byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        String secret = HexFormat.of().formatHex(bytes);
        try {
            Files.writeString(path, secret, LinkOption.NOFOLLOW_LINKS);
            return new LocalMaintenance(path, secret);
        } catch (IOException ex) {
            Files.deleteIfExists(path);
            throw ex;
        }
    }

    /// Returns null when this account has no such local server.
    public static String credential(String cluster, String member, long generation, String url) throws IOException {
        var path = file(cluster, member, generation, url);
        if (Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) return null;
        protect(path.getParent(), true, false);
        protect(path, false, false);
        try (var stream = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
            var value = new String(stream.readNBytes(65), StandardCharsets.US_ASCII);
            if (!value.matches("[0-9a-f]{64}")) throw new IOException("Invalid local maintenance credential");
            return value;
        }
    }

    /// Checks the maintenance-only credential of this process.
    public boolean accepts(String candidate) {
        return candidate != null
                && MessageDigest.isEqual(
                        secret.getBytes(StandardCharsets.US_ASCII), candidate.getBytes(StandardCharsets.US_ASCII));
    }

    @Override
    public void close() throws IOException {
        Files.deleteIfExists(file);
    }
}
