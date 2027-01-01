package io.fginc.legio.internal.data;

import io.fginc.legio.Member;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.internal.partition.EventMark;
import io.fginc.legio.internal.partition.EventPosition;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/** Messages of map events (ids 89–94, 99): subscriptions, and the events primaries send to subscribers. */
public final class EventMessages {

    private EventMessages() {}

    /**
     * Asks a data member to send the events of {@code map} to {@code subscriber}; answered by an
     * {@link io.fginc.legio.internal.net.Ack}. Sent again to a member that lost it ({@link Renew}): one that
     * already has the subscription changes nothing.
     *
     * @param resets the subscriber reads {@link Item#CLEARED} and {@link Item#RESET} items; a
     *               subscriber of the previous generation (field absent, false) gets a
     *               {@link Item#MARK} instead of the first, which it reports as a lost event, and
     *               nothing for the second
     * @param filter the changes wanted, {@code null} for all
     * @param established every data member had registered the subscription once: a member that does not
     *               know it may have made changes without applying the filter
     * @param follows the subscriber keeps the entries that match ({@link Maps#follow}): it gets their value
     *                after each change, never the one before, and {@link Item#STATED} items
     */
    public record Subscribe(
            String id,
            String map,
            boolean includeValues,
            Member subscriber,
            boolean resets,
            Maps.EventFilter filter,
            boolean established,
            boolean follows)
            implements Message {
        public static final MessageType<Subscribe> TYPE = new MessageType<>(
                90,
                Subscribe.class,
                in -> new Subscribe(
                        in.readUTF(),
                        in.readUTF(),
                        in.readBoolean(),
                        Wire.readMember(in),
                        Wire.appended(in, DataInput::readBoolean, false),
                        Wire.appended(in, Subscribe::readFilter, null),
                        Wire.appended(in, DataInput::readBoolean, false),
                        Wire.appended(in, DataInput::readBoolean, false)));

        private static Maps.EventFilter readFilter(DataInput in) throws IOException {
            byte kind = in.readByte();
            return switch (kind) {
                case 0 -> null;
                case 1 -> new Maps.EventFilter.Key(Wire.readBytes(in));
                case 2 -> new Maps.EventFilter.Matching(Wire.readBytes(in));
                default -> throw new IOException("Unknown event filter " + kind);
            };
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(id);
            out.writeUTF(map);
            out.writeBoolean(includeValues);
            Wire.writeMember(out, subscriber);
            out.writeBoolean(resets);
            switch (filter) {
                case null -> out.writeByte(0);
                case Maps.EventFilter.Key f -> {
                    out.writeByte(1);
                    Wire.writeBytes(out, f.key());
                }
                case Maps.EventFilter.Matching f -> {
                    out.writeByte(2);
                    Wire.writeBytes(out, f.predicate());
                }
            }
            out.writeBoolean(established);
            out.writeBoolean(follows);
        }
    }

    /** Answers a {@link Subscribe} this member cannot serve, its filter being unreadable here: asking again is useless. */
    public record SubscribeRefused(String reason) implements Message {
        public static final MessageType<SubscribeRefused> TYPE =
                new MessageType<>(94, SubscribeRefused.class, in -> new SubscribeRefused(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(Wire.refusal(reason));
        }
    }

    /**
     * The subscriptions a member counts on a data member to have, sent every second; answered by the
     * {@link Unknown} ones, which the subscriber then sends again.
     */
    public record Renew(List<Renewal> subscriptions) implements Message {
        /** Most subscriptions in a message, for about 400 KB. */
        static final int LIMIT = 10_000;

        /** @param established see {@link Subscribe#established} */
        public record Renewal(String id, boolean established) {}

        public static final MessageType<Renew> TYPE = new MessageType<>(99, Renew.class, in -> {
            int n = BoundedInput.count(in, 3);
            List<Renewal> subscriptions = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                subscriptions.add(new Renewal(in.readUTF(), in.readBoolean()));
            }
            return new Renew(subscriptions);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(subscriptions.size());
            for (Renewal subscription : subscriptions) {
                out.writeUTF(subscription.id());
                out.writeBoolean(subscription.established());
            }
        }
    }

    /** Answers a {@link Renew}: the ids this member has no subscription for. */
    public record Unknown(List<String> ids) implements Message {
        public static final MessageType<Unknown> TYPE = new MessageType<>(89, Unknown.class, in -> {
            int n = BoundedInput.count(in, 2);
            List<String> ids = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                ids.add(in.readUTF());
            }
            return new Unknown(ids);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(ids.size());
            for (String id : ids) {
                out.writeUTF(id);
            }
        }
    }

    /** Ends a subscription on a data member; answered by an {@link io.fginc.legio.internal.net.Ack}. */
    public record Unsubscribe(String id) implements Message {
        public static final MessageType<Unsubscribe> TYPE =
                new MessageType<>(91, Unsubscribe.class, in -> new Unsubscribe(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(id);
        }
    }

    /**
     * The process that numbers the events it sends: two of them may give out the same places, when the
     * later one knew nothing of the earlier.
     *
     * @param member  uuid of the member
     * @param process differs each time the member starts
     */
    public record Origin(String member, String process) {
        static Origin read(DataInput in) throws IOException {
            return new Origin(in.readUTF(), in.readUTF());
        }
    }

    /**
     * Events of one subscription, in the order the primary gave them out; answered by an {@link EventsAck}.
     *
     * @param origin the primary; {@code null} from a member of the previous generation (field absent)
     */
    public record Events(String id, List<Item> items, Origin origin) implements Message {
        public static final MessageType<Events> TYPE = new MessageType<>(92, Events.class, in -> {
            String id = in.readUTF();
            int n = BoundedInput.count(in, 1);
            List<Item> items = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                items.add(new Item(
                        in.readInt(),
                        new EventMark(in.readLong(), in.readLong()),
                        new EventMark(in.readLong(), in.readLong()),
                        in.readByte(),
                        Wire.readBytes(in),
                        Wire.readBytes(in),
                        Wire.readBytes(in)));
            }
            return new Events(id, items, Wire.appended(in, Origin::read, null));
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(id);
            out.writeInt(items.size());
            for (Item item : items) {
                out.writeInt(item.partition());
                out.writeLong(item.mark().epoch());
                out.writeLong(item.mark().seq());
                out.writeLong(item.prior().epoch());
                out.writeLong(item.prior().seq());
                out.writeByte(item.kind());
                Wire.writeBytes(out, item.key());
                Wire.writeBytes(out, item.oldValue());
                Wire.writeBytes(out, item.newValue());
            }
            if (origin != null) {
                out.writeUTF(origin.member());
                out.writeUTF(origin.process());
            }
        }
    }

    /** {@code known} false: the subscription is gone on the subscriber, stop sending. */
    public record EventsAck(boolean known) implements Message {
        public static final MessageType<EventsAck> TYPE =
                new MessageType<>(93, EventsAck.class, in -> new EventsAck(in.readBoolean()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeBoolean(known);
        }
    }

    /**
     * One event, or a {@link #MARK}: where the stream of a partition stood when the subscription
     * reached its primary. A filtered subscription has a stream of its own, that numbers only the
     * changes its filter selects.
     *
     * @param mark  the event's place in its partition's stream for the map
     * @param prior the latest event of earlier epochs its primary knew when it took the partition
     * @param kind  {@link Maps.EventType} ordinal, {@link #MARK}, {@link #CLEARED}, {@link #RESET},
     *              {@link #START}, {@link #GAP}, {@link #SOONER}, {@link #STATED}, {@link #LOADED} or
     *              {@link #UNREADABLE}
     */
    public record Item(
            int partition, EventMark mark, EventMark prior, byte kind, byte[] key, byte[] oldValue, byte[] newValue) {

        /** Kind of an item that carries no event, only a place in the stream. */
        public static final byte MARK = -1;

        /**
         * Kind of a numbered item that says the map was cleared in the partition: no key, a place in
         * the stream like an event. Sent only to subscriptions that announced {@link Subscribe#resets}.
         */
        public static final byte CLEARED = -2;

        boolean isMark() {
            return kind == MARK;
        }

        /**
         * Kind of an unnumbered item that says the partition changed on its primary outside the
         * numbered changes: a member took it under the epoch of {@link #mark}, or merged entries
         * from another copy. Read outside the stream's order. Sent only to subscriptions that
         * announced {@link Subscribe#resets}.
         */
        public static final byte RESET = -3;

        /**
         * Kind of an item that opens the stream of a filtered subscription on a primary: the stream
         * goes on from its place, and nothing selected was left out before it.
         */
        public static final byte START = -4;

        /**
         * As {@link #START}, from a primary that made changes without applying the filter, which it did
         * not know then: some of them may have been selected.
         */
        public static final byte GAP = -5;

        /**
         * Kind of a numbered item that says the entry of {@link #key} expires sooner than before, its value
         * unchanged ({@link Maps.EventSink#expiresSooner}). Sent only to subscriptions without filter that
         * announced {@link Subscribe#resets}.
         */
        public static final byte SOONER = -6;

        /**
         * Kind of an unnumbered item that says what the entry of {@link #key} is at this place of the
         * stream: it matches with {@link #newValue}, or the predicate failed on it when that is
         * {@code null}. Sent only to {@link Subscribe#follows} subscriptions.
         */
        public static final byte STATED = -7;

        /**
         * Kind of an unnumbered item that ends the answer to a {@link FollowMessages.Load}: the entries of
         * the partition were stated up to {@link #key}, or to the end when that is {@code null}.
         * {@link #newValue} is the {@link FollowMessages.Start#request}.
         */
        public static final byte LOADED = -8;

        /**
         * Kind of a numbered item that says the predicate failed on the new value of {@link #key}. Sent
         * only to {@link Subscribe#follows} subscriptions.
         */
        public static final byte UNREADABLE = -9;

        /** A {@link #LOADED} item. */
        static Item loaded(int partition, EventPosition at, byte[] last, long request) {
            return new Item(
                    partition,
                    at.mark(),
                    at.prior(),
                    LOADED,
                    last,
                    null,
                    ByteBuffer.allocate(Long.BYTES).putLong(request).array());
        }

        /** The request a {@link #LOADED} item answers. */
        long request() {
            return ByteBuffer.wrap(newValue).getLong();
        }

        boolean isStated() {
            return kind == STATED || kind == LOADED;
        }

        /** Whether the item takes a place in the stream; the others only say where it stands. */
        boolean isNumbered() {
            return !isMark() && !isStated();
        }

        /** What replaces a {@link #STATED} or {@link #LOADED} item that cannot be sent: the load starts again. */
        Item asReset() {
            return new Item(partition, mark, prior, RESET, null, null, null);
        }

        boolean isStart() {
            return kind == START || kind == GAP;
        }

        boolean isGap() {
            return kind == GAP;
        }

        /** The same place, for a stream some of whose selected changes may be unknown before it. */
        Item asGap() {
            return new Item(partition, mark, prior, GAP, null, null, null);
        }

        boolean isCleared() {
            return kind == CLEARED;
        }

        boolean isSooner() {
            return kind == SOONER;
        }

        boolean isReset() {
            return kind == RESET;
        }

        /** The same place as a {@link #MARK}, for a subscriber that does not read {@link #CLEARED} nor {@link #SOONER}. */
        Item asMark() {
            return new Item(partition, mark, prior, MARK, null, null, null);
        }

        /** The same item without values, for a subscription that does not want them. */
        Item withoutValues() {
            return oldValue == null && newValue == null
                    ? this
                    : new Item(partition, mark, prior, kind, key, null, null);
        }
    }
}
