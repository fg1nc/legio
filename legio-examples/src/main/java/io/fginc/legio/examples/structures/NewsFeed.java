package io.fginc.legio.examples.structures;

import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;

/** The same subscriber resumes at the second message, even on another member. */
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
        });
    }
}
