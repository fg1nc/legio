package io.fginc.legio;

import java.time.Instant;

/**
 * The certificates a member presents: the one of its links with the other members and, when it differs,
 * the one of its HTTPS API. Counters start at zero with the member.
 *
 * @param expires  when the first of these certificates expires
 * @param reloads  times new material replaced the previous one
 * @param failures refused replacements, a cause that lasts counting once
 * @param failure  why the files now in place are refused while the previous material stays in use; {@code
 *                 null} when the material in use is the one of the files. Never holds a password or a key
 */
public record TlsStatus(Instant expires, long reloads, long failures, String failure) {}
