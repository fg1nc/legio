package io.fginc.legio.files.api;

import io.fginc.legio.MemberInfo;

/**
 * How a file tree's blocks are stored, over the whole cluster ({@link LegioFiles#stats()}): how many
 * block positions its files have, how many distinct blocks hold them, and what waits for deletion.
 *
 * <p>In a deduplicated tree (the default for a tree in clear, see {@link FileTreeConfig}), files,
 * versions and positions that carry the same 4 MiB of bytes share one stored block, so
 * {@code storedBlocks} can be far below {@code fileBlocks}. In a tree without deduplication (an
 * encrypted tree) each position has its own block and the ratio stays 1. Each stored block is kept
 * on {@code backupCount + 1} members: {@link MemberInfo.Storage#blocks()} counts those copies, member
 * by member.
 *
 * <p>The figures are a scan of the tree's maps on every member, not a snapshot: writes running
 * meanwhile may be counted half. Contents being written or not yet freed count like the others.
 *
 * @param fileBlocks         block positions of the tree's contents: a 10 MiB file has 3
 * @param storedBlocks       distinct blocks those positions point to, stored once each (copies apart)
 * @param sharedBlocks       stored blocks used by more than one content (several files, or several
 *                           versions of one file); a block repeated inside one content is not counted
 * @param pendingGenerations retired copies of blocks no content uses any more, not yet deleted on
 *                           every member: normally 0 between two operations; more after a member
 *                           did not answer a deletion, until {@link LegioFiles#sweep()} removes them
 */
public record FileTreeStats(long fileBlocks, long storedBlocks, long sharedBlocks, long pendingGenerations) {

    /** A tree without any block. */
    public static final FileTreeStats EMPTY = new FileTreeStats(0, 0, 0, 0);

    /// `fileBlocks / storedBlocks`: how many block positions each stored block serves on average; 2.0
    /// means the tree takes half the space it would without deduplication. 1 for an empty tree.
    ///
    /// @return the ratio of logical block references to stored blocks
    public double deduplicationRatio() {
        return storedBlocks == 0 ? 1 : (double) fileBlocks / storedBlocks;
    }
}
