package io.fginc.legio.workflow;

import io.fginc.legio.Member;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.WorkflowHistory.Event.Kind;
import io.fginc.legio.workflow.WorkflowHistory.Usage;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/// The dated facts of a workflow, written with its [Progress]. Never changes: each decision gives another one.
///
/// It stays small, because the registry writes it again every few seconds: two times and some counts per step,
/// and [#MAX_EVENTS] events. No text comes from the application, except names of classes.
///
/// @param submitter member that accepted the workflow, or empty if [unknown][#unknown]
/// @param last time of the last decision, or [#NEVER] if unknown. No later fact is before it, whatever the clocks say
/// @param steps as in [Progress#steps]
/// @param events by time
/// @param dropped events that found no place
/// @param addresses as in [WorkflowHistory#addresses]
record History(
        String submitter,
        long last,
        List<Span> steps,
        List<Event> events,
        long dropped,
        Map<String, String> addresses) {
    static final int MAX_EVENTS = 300;
    /// Position of an event of the whole workflow.
    static final int WHOLE = -1;
    /// End of a wait that lasts.
    private static final long LASTS = Long.MIN_VALUE;
    /// Time of what did not happen.
    static final long NEVER = Long.MIN_VALUE;

    /// @param started first time the step could start, or [#NEVER]
    /// @param ended when its final state was decided, or [#NEVER]
    /// @param usage last one known, or null
    record Span(long started, long ended, Usage usage) {
        private static final Span NONE = new Span(NEVER, NEVER, null);
    }

    /// As [WorkflowHistory.Event], with the position of the step.
    record Event(
            Kind kind,
            int step,
            long from,
            long until,
            String member,
            Cause cause,
            long attempt,
            int count,
            String error) {
        Event {
            error = WorkflowHistory.Event.classOnly(error);
        }

        static Event waited(int step, Cause cause, long from, long until) {
            return new Event(Kind.WAIT, step, from, until, null, cause, 0, 0, null);
        }

        static Event waits(int step, Cause cause, long from) {
            return waited(step, cause, from, LASTS);
        }

        static Event failed(int step, long at, Cause cause, long attempt, String error) {
            return new Event(Kind.FAILURE, step, at, at, null, cause, attempt, 1, error);
        }

        boolean lasts() {
            return until == LASTS;
        }

        private Event until(long end) {
            return new Event(kind, step, from, Math.max(from, end), member, cause, attempt, count, error);
        }

        private boolean sameFailure(Event other) {
            return kind == Kind.FAILURE
                    && other.kind == Kind.FAILURE
                    && step == other.step
                    && cause == other.cause
                    && java.util.Objects.equals(error, other.error);
        }
    }

    History {
        steps = List.copyOf(steps);
        events = List.copyOf(events);
        addresses = Map.copyOf(addresses);
    }

    /// {@return the history of a workflow accepted now, before any step}
    static History first(int steps, Member submitter, long now) {
        return new History(
                submitter.uuid(),
                now,
                java.util.Collections.nCopies(steps, Span.NONE),
                List.of(),
                0,
                Map.of(submitter.uuid(), submitter.address().toString()));
    }

    /// {@return the history of a workflow recorded without one: no submitter, and nothing dated}
    static History unknown(int steps) {
        return new History("", NEVER, java.util.Collections.nCopies(steps, Span.NONE), List.of(), 0, Map.of());
    }

    // --- decisions

    /// The same, after a decision of the member that conducts.
    ///
    /// @param steps what the steps become
    /// @param facts events since the last decision, with the waits that last. The former waits that lasted are
    ///     replaced by these
    /// @param used by position, what is newly known
    History decided(List<Progress.Step> steps, Collection<Event> facts, Map<Integer, Usage> used, long clock) {
        long now = Math.max(last, clock);
        var spans = new ArrayList<Span>();
        for (int i = 0; i < steps.size(); i++) {
            var span = this.steps.get(i);
            var state = steps.get(i).state();
            long started = span.started() == NEVER && state == StepState.RUNNING ? now : span.started();
            long ended = span.ended() == NEVER && state.terminal() ? now : span.ended();
            var usage = used.getOrDefault(i, span.usage());
            spans.add(new Span(started, ended, usage));
        }
        var kept =
                new ArrayList<>(events.stream().filter(event -> !event.lasts()).toList());
        for (var fact : facts) add(kept, fact);
        return with(now, spans, kept, addresses);
    }

    /// The same, with a new conductor.
    ///
    /// @param cause why the former one was replaced
    History takenOver(Member member, Cause cause, long clock) {
        return interrupted(Kind.TAKEOVER, last == NEVER ? clock : last, member, cause, clock);
    }

    /// The same, asked to stop through this member, which conducts from now on.
    History cancelled(Member member, long clock) {
        return interrupted(Kind.CANCELLATION, Math.max(last, clock), member, null, clock);
    }

    /// Nobody knows whether a wait went on after the last decision.
    private History interrupted(Kind kind, long from, Member member, Cause cause, long clock) {
        long now = Math.max(last, clock);
        var kept = new ArrayList<Event>();
        for (var event : events) kept.add(event.lasts() ? event.until(last) : event);
        kept.add(new Event(kind, WHOLE, from, now, member.uuid(), cause, 0, 0, null));
        var known = new TreeMap<>(addresses);
        // An event left out takes the address of its member with it.
        known.keySet()
                .removeIf(uuid ->
                        !uuid.equals(submitter) && kept.stream().noneMatch(event -> uuid.equals(event.member())));
        known.put(member.uuid(), member.address().toString());
        return with(now, steps, kept, known);
    }

    /// A destination that is down for hours gives one event, not one per attempt.
    private static void add(List<Event> kept, Event fact) {
        for (int i = kept.size() - 1; fact.kind() == Kind.FAILURE && i >= 0; i--) {
            var former = kept.get(i);
            if (former.kind() != Kind.FAILURE || former.step() != fact.step()) continue;
            if (!former.sameFailure(fact)) break;
            kept.set(
                    i,
                    new Event(
                            Kind.FAILURE,
                            fact.step(),
                            former.from(),
                            Math.max(former.until(), fact.until()),
                            null,
                            fact.cause(),
                            fact.attempt(),
                            former.count() + 1,
                            fact.error()));
            return;
        }
        kept.add(fact);
    }

    private History with(long now, List<Span> spans, List<Event> kept, Map<String, String> addresses) {
        kept.sort(Comparator.comparingLong(Event::from));
        long dropped = this.dropped;
        while (kept.size() > MAX_EVENTS) {
            var counts = new HashMap<Integer, Integer>();
            for (var event : kept) counts.merge(event.step(), 1, Integer::sum);
            int most = java.util.Collections.max(counts.entrySet(), Map.Entry.comparingByValue())
                    .getKey();
            for (int i = 0; i < kept.size(); i++) {
                if (kept.get(i).step() != most) continue;
                kept.remove(i);
                break;
            }
            dropped++;
        }
        return new History(submitter, now, spans, kept, dropped, addresses);
    }

    // --- bytes

    void write(DataOutput out) throws IOException {
        out.writeUTF(submitter);
        out.writeLong(last);
        for (var step : steps) {
            out.writeLong(step.started());
            out.writeLong(step.ended());
            out.writeBoolean(step.usage() != null);
            if (step.usage() != null) write(out, step.usage());
        }
        out.writeInt(events.size());
        for (var event : events) {
            out.writeUTF(event.kind().name());
            out.writeInt(event.step());
            out.writeLong(event.from());
            out.writeLong(event.until());
            Codec.writeString(out, event.member());
            Codec.writeString(out, event.cause() == null ? null : event.cause().name());
            out.writeLong(event.attempt());
            out.writeInt(event.count());
            Codec.writeString(out, event.error());
        }
        out.writeLong(dropped);
        out.writeInt(addresses.size());
        for (var member : new TreeMap<>(addresses).entrySet()) {
            out.writeUTF(member.getKey());
            out.writeUTF(member.getValue());
        }
    }

    private static void write(DataOutput out, Usage usage) throws IOException {
        Codec.writeString(out, usage.job());
        out.writeLong(usage.done());
        out.writeLong(usage.total());
        out.writeLong(usage.failed());
        out.writeLong(usage.tasks());
        out.writeLong(usage.retries());
        out.writeLong(usage.stageMillis());
        out.writeLong(usage.shuffledBytes());
        out.writeLong(usage.receivedBytes());
    }

    /// @param count steps of the workflow
    static History read(DataInput in, int count) throws IOException {
        String submitter = in.readUTF();
        long last = in.readLong();
        var steps = new ArrayList<Span>();
        for (int i = 0; i < count; i++) {
            steps.add(new Span(in.readLong(), in.readLong(), in.readBoolean() ? readUsage(in) : null));
        }
        var events = new ArrayList<Event>();
        for (int i = BoundedInput.count(in, 37); i > 0; i--) {
            var kind = Kind.valueOf(in.readUTF());
            int step = in.readInt();
            long from = in.readLong();
            long until = in.readLong();
            String member = Codec.readString(in);
            String cause = Codec.readString(in);
            events.add(new Event(
                    kind,
                    step,
                    from,
                    until,
                    member,
                    cause == null ? null : Cause.valueOf(cause),
                    in.readLong(),
                    in.readInt(),
                    Codec.readString(in)));
        }
        long dropped = in.readLong();
        var addresses = new HashMap<String, String>();
        for (int i = BoundedInput.count(in, 4); i > 0; i--) addresses.put(in.readUTF(), in.readUTF());
        return new History(submitter, last, steps, events, dropped, addresses);
    }

    private static Usage readUsage(DataInput in) throws IOException {
        return new Usage(
                Codec.readString(in),
                in.readLong(),
                in.readLong(),
                in.readLong(),
                in.readLong(),
                in.readLong(),
                in.readLong(),
                in.readLong(),
                in.readLong());
    }
}
