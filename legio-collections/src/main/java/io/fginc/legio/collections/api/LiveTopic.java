package io.fginc.legio.collections.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.collections.LiveTopics;
import io.fginc.legio.spi.ServiceDirectory.Capability;

/// Best-effort broadcasts between Java members. Enable [#SERVICE] on participating members.
/// Independent from [io.fginc.legio.ReliableTopic], even under the same name. No messages or
/// positions are recovered after restarting. There is no replay or delivery guarantee.
///
/// @param <E> message type, using compatible member serializers throughout the cluster
public interface LiveTopic<E> {
    /// Opt in with `LegioConfig.builder().service(LiveTopic.SERVICE)`.
    Capability SERVICE = new Capability("live-topic", 1);

    /// Opens a handle. No channel data is allocated until a listener registers.
    /// @param <E> message type
    /// @param member running member with the service enabled
    /// @param name exact channel name, following map naming rules and at most 120 UTF-16 code units
    /// @return handle bound to this process
    static <E> LiveTopic<E> on(LegioNode member, String name) {
        var context = MemberContext.of(member);
        var service = context.engine(LiveTopics.class);
        if (service == null) throw new IllegalStateException("Enable LiveTopic.SERVICE on this member");
        return service.topic(context, name);
    }

    /// The publisher's view of one broadcast. Counts members, including the publisher if eligible,
    /// even if they had no listeners. A missing reply does not imply non-delivery.
    /// @param targeted eligible members known at send time
    /// @param acknowledged members that confirmed handling the request, independently of listener progress
    record Publication(int targeted, int acknowledged) {}

    /// Sends once to each visible service instance in parallel and waits for replies or timeouts.
    /// A target orders requests on arrival. Awaiting successful calls preserves that order for
    /// successive sends to the same target. Concurrent calls have no cluster-wide ordering.
    /// @param message non-null value
    /// @return member acknowledgements, independent of listener progress
    /// @throws InterruptedException if interrupted while waiting, after sends may have occurred
    Publication publish(E message) throws InterruptedException;

    /// Registers with a queue of up to 1024 pending messages.
    /// @param listener callback called in arrival order
    /// @return registration to close when messages are no longer wanted
    default Registration addMessageListener(TopicListener<E> listener) {
        return addMessageListener(1024, listener);
    }

    /// Listens from registration on. Each registration numbers local arrivals from zero. The cursor
    /// is diagnostic only. Calls are serial per listener, isolated from other listeners. A full
    /// queue discards new arrivals until drained, then reports their count to
    /// [TopicListener#onLost]. Unreadable messages are also reported. Network losses are invisible.
    /// Closing a registration discards its pending messages without interrupting an active callback.
    /// @param capacity pending messages, 1 to 10,000, also bounded at approximately 64 MiB
    /// @param listener callback for this process only
    /// @return independent registration, closed automatically when the member stops
    Registration addMessageListener(int capacity, TopicListener<E> listener);
}
