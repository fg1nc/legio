package io.fginc.legio.nuntius;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.protocol.ServiceWire;

/** A reference reached through a server. */
record RemoteReference(PortableCall call, String name) implements LegioReference<String> {

    RemoteReference(Nuntius client, String name) {
        this(
                new PortableCall(
                        client,
                        "reference/",
                        Capabilities.ATOMIC_REFERENCE,
                        "the reference " + name,
                        "read the value before trying again"),
                name);
    }

    @Override
    public String get() {
        return call.now("get", false, PortableCall::value, name);
    }

    @Override
    public void set(String value) {
        call.now("set", true, PortableCall::nothing, name, TextEntries.reference(value));
    }

    @Override
    public String getAndSet(String value) {
        return call.now("get-and-set", true, PortableCall::value, name, TextEntries.reference(value));
    }

    @Override
    public boolean compareAndSet(String expected, String update) {
        return call.now(
                "compare-and-set",
                true,
                answer -> ServiceWire.flag(PortableCall.value(answer)),
                name,
                TextEntries.reference(expected),
                TextEntries.reference(update));
    }
}
