package io.fginc.legio.nuntius;

import java.io.IOException;

/**
 * A non-2xx answer of the server, other than the 404 of a {@code get} or a {@code remove}. The message
 * reads {@code Legio HTTP <code>: <body>}; {@link #statusCode()} tells 401 (missing or unknown token)
 * and 403 (token without the right) apart from server errors.
 */
public final class HttpStatusException extends IOException {
    private static final long serialVersionUID = 1L;

    private final int statusCode;
    private final String body;

    /// Records the HTTP status code and response body of a failed request.
    ///
    /// @param statusCode HTTP status returned by the server
    /// @param body text of the error response
    public HttpStatusException(int statusCode, String body) {
        super("Legio HTTP " + statusCode + ": " + body);
        this.statusCode = statusCode;
        this.body = body;
    }

    /// {@return the HTTP status code, such as 401, 403, 500 or 503}
    public int statusCode() {
        return statusCode;
    }

    /// {@return the response body as the server sent it, often a one-line reason; may be empty}
    public String body() {
        return body;
    }
}
