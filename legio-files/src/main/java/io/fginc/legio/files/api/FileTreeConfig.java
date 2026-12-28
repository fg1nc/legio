package io.fginc.legio.files.api;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.MapConfig;

/**
 * Settings of one file tree, given by name in {@link LegioConfig.Builder#storagePolicy(String, LegioConfig.StoragePolicy)}.
 * A tree without settings uses {@link #DEFAULT}.
 *
 * <pre>{@code
 * LegioConfig.builder()
 *     .service(LegioFiles.SERVICE)
 *     .keyProvider(KeyProvider.fromEnvironment())
 *     .storagePolicy("secret-*", FileTreeConfig.builder().encrypted(true).build())
 * }</pre>
 */
public final class FileTreeConfig implements LegioConfig.StoragePolicy {

    /** Not encrypted, deduplicated. */
    public static final FileTreeConfig DEFAULT = builder().build();

    private final boolean encrypted;
    private final boolean deduplicated;

    private FileTreeConfig(Builder b) {
        this.encrypted = b.encrypted;
        this.deduplicated = b.deduplicated != null ? b.deduplicated : !b.encrypted;
    }

    /// Starts with an unencrypted tree that deduplicates blocks.
    ///
    /// @return a new builder with the default policy
    public static Builder builder() {
        return new Builder();
    }

    /// {@return whether the tree is encrypted in the JVMs that use it; see {@link Builder#encrypted}}
    public boolean encrypted() {
        return encrypted;
    }

    /// {@return whether identical blocks of the tree are stored once; see {@link Builder#deduplicated}}
    public boolean deduplicated() {
        return deduplicated;
    }

    @Override
    public String toString() {
        return "FileTreeConfig[encrypted=" + encrypted + ", deduplicated=" + deduplicated + "]";
    }

    /** Configures encryption and block deduplication for a shared file tree. */
    public static final class Builder {
        private boolean encrypted;
        private Boolean deduplicated;

        private Builder() {}

        /// `true` encrypts the tree end to end (default `false`), like an {@linkplain
        /// MapConfig.Builder#encrypted encrypted map}: every block of content, the metadata of each file
        /// (size, dates) and the paths themselves are sealed in the JVM that writes them, and the members
        /// store only sealed bytes and HMACs of the paths. They still see the tree's name, how many files
        /// and blocks it has, and the size of each block. Needs a {@link LegioConfig.Builder#keyProvider
        /// key provider} on every JVM that reads or writes the tree.
        ///
        /// @param v whether to encrypt the stored contents
        /// @return this builder for chaining
        public Builder encrypted(boolean v) {
            encrypted = v;
            return this;
        }

        /// `true` stores identical blocks once (default: `true` for a plain tree,
        /// `false` for an encrypted one). A block is named by the SHA-256 of its bytes: files
        /// written again, copies and versions that share most of their content take the space of the
        /// blocks that differ. Blocks are only shared inside one tree, never between two trees.
        ///
        /// In an encrypted tree the members only see an HMAC of each name, keyed by the tree's key,
        /// so they cannot compare blocks with those of another tree or with a known file. They can
        /// still tell that two blocks of the same tree are equal (one stored block instead of two),
        /// and a writer of the tree can learn whether some block already exists in it by watching the
        /// storage grow. That is why an encrypted tree does not deduplicate unless asked to.
        ///
        /// `false` stores every block of every content separately.
        ///
        /// @param v whether identical file blocks can share storage
        /// @return this builder for chaining
        public Builder deduplicated(boolean v) {
            deduplicated = v;
            return this;
        }

        /// Creates the tree settings. By default, enabling encryption turns off deduplication.
        ///
        /// @return a configuration capturing the selected settings
        public FileTreeConfig build() {
            return new FileTreeConfig(this);
        }
    }
}
