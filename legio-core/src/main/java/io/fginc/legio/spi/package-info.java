/**
 * Extension points of Legio. Each interface has a default implementation; another one can be given
 * through {@link io.fginc.legio.LegioConfig.Builder}.
 *
 * <ul>
 *   <li>{@link io.fginc.legio.spi.Transport}: how nodes exchange bytes (default: TCP)</li>
 *   <li>{@link io.fginc.legio.spi.Discovery}: where to find other nodes (default: multicast and seeds)</li>
 *   <li>{@link io.fginc.legio.spi.Serializer}: how keys and values become bytes (default: a compact
 *       format, extended per type by {@link io.fginc.legio.spi.TypeSerializer}s written on
 *       {@link io.fginc.legio.spi.ValueWriter} and read from {@link io.fginc.legio.spi.ValueReader})</li>
 *   <li>{@link io.fginc.legio.spi.Clock}: physical time (replaced by a simulated clock in tests)</li>
 *   <li>{@link io.fginc.legio.spi.PartitionStore}: where a node keeps its partitions (default: memory)</li>
 *   <li>{@link io.fginc.legio.spi.OffHeapStoreProvider}: the {@link io.fginc.legio.spi.OffHeapStore} of the maps
 *       kept outside the heap (found with {@link java.util.ServiceLoader}: {@code legio-offheap})</li>
 *   <li>{@link io.fginc.legio.spi.BlockStore}: where a node keeps the blocks of file contents (default:
 *       memory; built in: disk)</li>
 * </ul>
 */
package io.fginc.legio.spi;
