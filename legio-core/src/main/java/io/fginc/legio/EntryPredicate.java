package io.fginc.legio;

import java.io.Serializable;

/**
 * A condition on the entries of a {@link LegioMap}, evaluated by each member on the entries it is
 * primary for: {@link LegioMap#values(EntryPredicate)}, {@link LegioMap#keySet(EntryPredicate)},
 * {@link LegioMap#entrySet(EntryPredicate)}, {@link LegioMap#project} and {@link LegioMap#aggregate}.
 *
 * <pre>{@code
 * LegioMap<String, Person> people = legio.memberMap("people");
 * Collection<Person> adults = people.values((id, p) -> p.age() >= 18);          // any code: a scan
 * Collection<Person> parisians = people.values(Predicates.equal("city", "Paris")); // may use an index
 * }</pre>
 *
 * <p><b>How it travels.</b> Like an {@link EntryProcessor}: Java serialization, captured variables
 * included (a lambda is serializable as soon as its target type is {@code EntryPredicate}). Each
 * member deserializes the predicate, the keys and the values: their classes must be on its class
 * path. Keep it a pure function of the entry: it may run on any member, several times, and must not
 * call the cluster.
 *
 * <p><b>Indexes.</b> A lambda is opaque: the members test it on every entry. The conditions built by
 * {@code io.fginc.legio.query.Predicates} name attributes, and a member uses the indexes of the map
 * ({@link MapConfig.Builder#index}) to find the candidates of {@code equal}, {@code in} and range
 * conditions, alone or combined with {@code and} and {@code or}.
 *
 * <p>Refused on encrypted maps: the members only hold sealed values.
 *
 * @param <K> key type
 * @param <V> value type
 */
@FunctionalInterface
public interface EntryPredicate<K, V> extends Serializable {

    /// Whether the entry matches; an exception fails the whole query.
    ///
    /// @param key current entry key
    /// @param value current entry value
    /// @return whether this entry matches the condition
    /// @throws Exception if the entry cannot be evaluated
    boolean test(K key, V value) throws Exception;
}
