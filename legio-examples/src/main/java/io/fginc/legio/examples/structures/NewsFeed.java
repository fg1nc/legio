package io.fginc.legio.examples.structures;

import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioTopic;
import io.fginc.legio.api.TopicRegistration;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** A subscriber resumes on another member, then listeners receive the messages as they come. */
public final class NewsFeed {
    private NewsFeed() {}

    public static void main(String[] args) throws Exception {
        Demos.main("topic");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "the subscriber \"reader\" resumes on the other member", (a, b) -> {
            var news = a.<String>memberTopic("news", 4);
            news.publish("first");
            news.publish("second");
            Pair.show(out, "first", news.subscribe("reader").poll());
            // A temporary reader can replay a sequence without moving the named subscriber.
            Pair.show(out, "first", news.read(0, 1).messages().getFirst());
            Pair.show(
                    out, "second", b.memberTopic("news", 4).subscribe("reader").poll());

            out.step("a listener goes on from the position of \"reader\"");
            var received = new LinkedBlockingQueue<String>();
            var reader = b.<String>memberTopic("news", 4)
                    .addMessageListener("reader", message -> received.add(message.value()));
            // Returns at once. The future gives the sequence of the message.
            CompletableFuture<Long> sent = news.publishAsync("third");
            Pair.show(out, "third", received.poll(10, TimeUnit.SECONDS));
            Pair.show(out, 2L, sent.get(10, TimeUnit.SECONDS));
            reader.close();

            out.step("the same listener code for a member and the HTTP client");
            Pair.show(out, List.of("rain", "wind", "snow"), alerts(b));
        });
    }

    /** Pass a member or {@code Nuntius.connect(...)}: the contract is the same. */
    static List<String> alerts(Legio legio) throws Exception {
        LegioTopic<String> alerts = legio.topic("alerts", 4);
        var received = new LinkedBlockingQueue<String>();
        TopicRegistration listener = alerts.addMessageListener(message -> received.add(message.value()));
        try {
            alerts.publishAsync("rain");
            alerts.publishAllAsync(List.of("wind", "snow"));
            var values = new ArrayList<String>();
            while (values.size() < 3) values.add(received.poll(10, TimeUnit.SECONDS));
            return values;
        } finally {
            listener.close();
        }
    }
}
