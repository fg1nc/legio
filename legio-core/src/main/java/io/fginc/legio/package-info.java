/**
 * Start a cluster member, access shared data and run distributed computations from Java.
 *
 * <p>Save this example as {@code EvenIds.java} with {@code import io.fginc.legio.*;} at the top.
 * It starts one local member without discovery. Each action runs while the member
 * is open. The example stores the number of even IDs in a named map.
 *
 * <pre>{@code
 * class EvenIds {
 *     public static void main(String[] args) {
 *         var config = LegioConfig.builder()
 *                 .clusterName("demo")
 *                 .multicast(false)
 *                 .build();
 *         try (var node = LegioNode.start(config)) {
 *             long even = java.util.stream.LongStream.range(1, 25).filter(id -> id % 2 == 0).count();
 *             LegioMap<String, Long> totals = node.memberMap("totals");
 *             totals.put("even", even);
 *             System.out.println(totals.get("even")); // 12
 *         }
 *     }
 * }
 * }</pre>
 *
 * <p>Choose an entry point according to the work:
 * <ul>
 *   <li>{@link LegioNode#memberMap(String)} for partitioned key-value data. Use an {@link EntryProcessor}
 *       to update an entry on its primary without a separate round trip to read it.</li>
 *   <li>{@link LegioNode#service(Class)} for optional local service views.</li>
 *   <li>{@link LegioNode#executor()} for individual tasks on selected members.</li>
 * </ul>
 *
 * <p>To connect multiple members, configure discovery in {@link LegioConfig.Builder}. Use only
 * trusted members and make application classes available on each member that executes your code. For lambdas, allow the enclosing class and its
 * generated lambda classes on each member via {@link LegioConfig.Builder#javaSerializationAllow}.
 */
package io.fginc.legio;
