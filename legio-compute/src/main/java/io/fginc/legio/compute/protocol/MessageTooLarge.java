package io.fginc.legio.compute.protocol;

import java.io.IOException;

/**
 * A message was not sent: encoded, it exceeds {@code maxMessageBytes}. Sending it again fails the
 * same way; what it carries has to be cut, or the limit raised on every member.
 */
public final class MessageTooLarge extends IOException {

    public MessageTooLarge(String message) {
        super(message);
    }
}
