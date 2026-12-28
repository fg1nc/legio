package io.fginc.legio.examples.rostra;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/// Shared Rostra conversations. The HTTP session supplies the authenticated user, never a request parameter.
/// Each conversation is one bounded map entry so its primary can serialize posts, votes and reactions.
public final class Forum {
    private static final int HISTORY = 100;
    private static final int MAX_ROOMS = 32;
    private static final int MAX_VOTERS = 128;
    private static final Duration ONLINE = Duration.ofSeconds(30);
    private static final Duration TYPING = Duration.ofSeconds(4);
    private static final Duration DM_IDLE = Duration.ofDays(1);
    private static final Pattern SLUG = Pattern.compile("[a-z0-9][a-z0-9-]{0,31}");
    private static final Pattern ID = Pattern.compile("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}");
    private static final Set<String> EMOJI = Set.of("👍", "❤️", "😂", "🔥", "🎉", "👀");
    private static final List<Room> DEFAULT_ROOMS =
            List.of(new Room("general", "Général"), new Room("dev", "Développement"), new Room("detente", "Détente"));

    /// A public identity, separate from the secret that authenticates a session.
    public record User(String id, String name, String avatar) implements Serializable {}

    /// Public channel identifier and display name.
    public record Room(String id, String name) {}

    /// Snapshot of the directory, presence and one conversation. Typing excludes the viewer.
    public record State(List<Room> rooms, List<User> online, List<User> typing, List<Message> messages) {}

    /// Message time is in epoch milliseconds. Votes associate a user ID with a zero-based poll option.
    public record Message(
            String id,
            User author,
            long time,
            String text,
            Map<String, List<String>> reactions,
            List<String> options,
            Map<String, Integer> votes,
            String attachment,
            String filename) {}

    private record Presence(User user, String typingIn, long typingUntil) {}

    private final LegioMap<String, List<Room>> directory;
    private final LegioMap<String, List<Message>> history;
    private final LegioMap<String, Presence> presence;
    private final LegioMap<String, Map<String, User>> inbox;
    private final LegioMap<String, Integer> counters;

    /// @param node local member of a cluster running Rostra on each data member
    public Forum(LegioNode node) {
        directory = node.memberMap("rostra.rooms");
        history = node.memberMap("rostra.history");
        presence = node.memberMap("rostra.presence");
        inbox = node.memberMap("rostra.inbox");
        counters = node.memberMap("rostra.counters");
    }

    // A LAN process has its own HTTP sessions. Allocate default identities on the cluster.
    int nextGuest() {
        return counters.executeOnKey("guest", entry -> {
            int number = entry.exists() ? entry.value() : 0;
            entry.setValue(number + 1);
            return number;
        });
    }

    Map<String, User> unread(User me, String room) {
        var senders = inbox.getOrDefault(me.id(), Map.of());
        if (!senders.containsKey(room)) return senders;
        return inbox.executeOnKey(me.id(), entry -> {
            if (!entry.exists()) return Map.of();
            var remaining = new LinkedHashMap<>(entry.value());
            remaining.remove(room);
            entry.setValue(remaining, DM_IDLE);
            return remaining;
        });
    }

    /// Starts a fresh guest session. Identical display names do not share an identity.
    ///
    /// @param name display name, up to 32 characters
    /// @param avatar avatar number from 1 to 8
    /// @return the new session's public user
    public User join(String name, String avatar) {
        return identify(UUID.randomUUID().toString(), name, avatar);
    }

    /// Updates the public identity without rewriting earlier messages.
    ///
    /// @param me current session user
    /// @param name new display name
    /// @param avatar avatar number from 1 to 8
    /// @return the updated user with the original ID
    public User rename(User me, String name, String avatar) {
        return identify(me.id(), name, avatar);
    }

    private User identify(String id, String name, String avatar) {
        if (avatar == null || !avatar.matches("[1-8]")) throw new IllegalArgumentException("Avatar inconnu.");
        User user = new User(id, label(name, 32), avatar);
        presence.set(id, new Presence(user, null, 0), ONLINE);
        return user;
    }

    /// @param me user leaving this session, removed immediately from presence and typing indicators
    public void leave(User me) {
        presence.delete(me.id());
    }

    /// Refreshes the caller's presence and reads the last 100 messages in posting order.
    ///
    /// @param me current session user
    /// @param room public slug or `dm:` followed by the other user's ID
    /// @return the conversation and the users currently online
    public State state(User me, String room) {
        List<Room> rooms = rooms();
        String key = conversation(me, room, rooms, false);
        presence.executeOnKey(me.id(), entry -> {
            // A heartbeat must not erase a typing notification or roll back a concurrent rename.
            entry.setValue(entry.exists() ? entry.value() : new Presence(me, null, 0), ONLINE);
            return null;
        });
        long now = System.currentTimeMillis();
        var online = new ArrayList<User>();
        var typing = new ArrayList<User>();
        for (Presence p : presence.values()) {
            online.add(p.user());
            if (!p.user().id().equals(me.id()) && key.equals(p.typingIn()) && now < p.typingUntil()) {
                typing.add(p.user());
            }
        }
        var order =
                Comparator.comparing(User::name, String.CASE_INSENSITIVE_ORDER).thenComparing(User::id);
        online.sort(order);
        typing.sort(order);
        return new State(rooms, online, typing, history.getOrDefault(key, List.of()));
    }

    /// @param me user composing a message
    /// @param room conversation in which to show the indicator for four seconds
    public void typing(User me, String room) {
        String key = conversation(me, room, rooms(), true);
        presence.set(me.id(), new Presence(me, key, System.currentTimeMillis() + TYPING.toMillis()), ONLINE);
    }

    /// @param me author
    /// @param room conversation
    /// @param text non-blank message, up to 2,000 characters
    public void post(User me, String room, String text) {
        append(me, room, content(text, 2000), List.of(), null, null);
    }

    /// Publishes an attachment already stored by the file service.
    ///
    /// @param me author
    /// @param room conversation
    /// @param attachment file ID, independent of the display name
    /// @param filename display name without a path
    /// @param text optional caption
    public void attach(User me, String room, String attachment, String filename, String text) {
        String file = label(filename, 180);
        if (attachment == null
                || !ID.matcher(attachment).matches()
                || file.contains("/")
                || file.contains("\\")
                || file.equals(".")
                || file.equals("..")) {
            throw new IllegalArgumentException("Fichier invalide.");
        }
        append(me, room, text == null || text.isBlank() ? "" : content(text, 2000), List.of(), attachment, file);
    }

    /// @param me author
    /// @param room conversation
    /// @param question poll question, up to 240 characters
    /// @param options two to six distinct answers of up to 80 characters
    public void poll(User me, String room, String question, List<String> options) {
        if (options == null || options.size() < 2 || options.size() > 6) {
            throw new IllegalArgumentException("Choisis entre 2 et 6 réponses.");
        }
        var answers = options.stream().map(s -> label(s, 80)).toList();
        if (answers.stream().map(s -> s.toLowerCase(Locale.ROOT)).distinct().count() != answers.size()) {
            throw new IllegalArgumentException("Chaque réponse doit être différente.");
        }
        append(me, room, label(question, 240), answers, null, null);
    }

    private void append(User me, String room, String text, List<String> options, String attachment, String filename) {
        String key = conversation(me, room, rooms(), true);
        String id = UUID.randomUUID().toString();
        history.executeOnKey(key, entry -> {
            var messages = new ArrayList<Message>();
            if (entry.exists()) messages.addAll(entry.value());
            if (messages.size() == HISTORY) messages.removeFirst();
            messages.add(new Message(
                    id, me, System.currentTimeMillis(), text, Map.of(), options, Map.of(), attachment, filename));
            entry.setValue(messages, retention(key));
            return null;
        });
        if (room.startsWith("dm:")) {
            inbox.executeOnKey(room.substring(3), entry -> {
                var senders = new LinkedHashMap<String, User>();
                if (entry.exists()) senders.putAll(entry.value());
                senders.put("dm:" + me.id(), me);
                entry.setValue(senders, DM_IDLE);
                return null;
            });
        }
        presence.set(me.id(), new Presence(me, null, 0), ONLINE);
    }

    /// Toggles a reaction for the current user.
    ///
    /// @param me reacting user
    /// @param room conversation
    /// @param messageId message within this conversation
    /// @param emoji supported reaction
    public void react(User me, String room, String messageId, String emoji) {
        if (emoji == null || !EMOJI.contains(emoji)) throw new IllegalArgumentException("Réaction inconnue.");
        update(me, room, messageId, message -> {
            var reactions = new LinkedHashMap<>(message.reactions());
            var users = new ArrayList<>(reactions.getOrDefault(emoji, List.of()));
            if (!users.remove(me.id())) {
                if (users.size() >= MAX_VOTERS) throw new IllegalArgumentException("Trop de réactions.");
                users.add(me.id());
            }
            if (users.isEmpty()) reactions.remove(emoji);
            else reactions.put(emoji, users);
            return new Message(
                    message.id(),
                    message.author(),
                    message.time(),
                    message.text(),
                    reactions,
                    message.options(),
                    message.votes(),
                    message.attachment(),
                    message.filename());
        });
    }

    /// Casts or changes a vote. Each user has one vote per poll.
    ///
    /// @param me voter
    /// @param room conversation
    /// @param messageId ID of the poll
    /// @param option zero-based option index
    public void vote(User me, String room, String messageId, int option) {
        update(me, room, messageId, message -> {
            if (option < 0 || option >= message.options().size())
                throw new IllegalArgumentException("Réponse inconnue.");
            var votes = new LinkedHashMap<>(message.votes());
            votes.put(me.id(), option);
            if (votes.size() > MAX_VOTERS) throw new IllegalArgumentException("Trop de votes.");
            return new Message(
                    message.id(),
                    message.author(),
                    message.time(),
                    message.text(),
                    message.reactions(),
                    message.options(),
                    votes,
                    message.attachment(),
                    message.filename());
        });
    }

    @FunctionalInterface
    private interface Edit extends Serializable {
        Message apply(Message message);
    }

    private void update(User me, String room, String messageId, Edit edit) {
        String key = conversation(me, room, rooms(), false);
        history.executeOnKey(key, entry -> {
            if (entry.exists()) {
                var messages = new ArrayList<>(entry.value());
                for (int i = 0; i < messages.size(); i++) {
                    if (messages.get(i).id().equals(messageId)) {
                        messages.set(i, edit.apply(messages.get(i)));
                        entry.setValue(messages, retention(key));
                        return null;
                    }
                }
            }
            throw new IllegalArgumentException("Message introuvable.");
        });
    }

    /// @param me current session user
    /// @param slug new public channel ID, up to 32 ASCII letters, digits or hyphens
    public void createRoom(User me, String slug) {
        if (me == null || slug == null || !SLUG.matcher(slug).matches()) {
            throw new IllegalArgumentException("Choisis un nom de salon en minuscules, chiffres et tirets.");
        }
        directory.executeOnKey("public", entry -> {
            var rooms = new ArrayList<>(entry.exists() ? entry.value() : DEFAULT_ROOMS);
            if (rooms.stream().anyMatch(r -> r.id().equals(slug)))
                throw new IllegalArgumentException("Ce salon existe déjà.");
            if (rooms.size() >= MAX_ROOMS) throw new IllegalArgumentException("Trop de salons.");
            rooms.add(new Room(slug, slug));
            entry.setValue(rooms);
            return null;
        });
    }

    private List<Room> rooms() {
        return directory.getOrDefault("public", DEFAULT_ROOMS);
    }

    // Only the peer ID crosses the HTTP boundary. A caller never gets to supply the full key.
    private String conversation(User me, String room, List<Room> rooms, boolean requireOnline) {
        if (room != null && room.startsWith("dm:")) {
            String peer = room.substring(3);
            if (!ID.matcher(peer).matches() || peer.equals(me.id()))
                throw new IllegalArgumentException("Destinataire invalide.");
            if (requireOnline && !presence.containsKey(peer))
                throw new IllegalArgumentException("Destinataire hors ligne.");
            return me.id().compareTo(peer) < 0 ? "dm:" + me.id() + ":" + peer : "dm:" + peer + ":" + me.id();
        }
        if (rooms.stream().noneMatch(r -> r.id().equals(room))) throw new IllegalArgumentException("Salon inconnu.");
        return room;
    }

    private static Duration retention(String key) {
        return key.startsWith("dm:") ? DM_IDLE : Duration.ZERO;
    }

    private static String label(String value, int limit) {
        String text = content(value, limit);
        if (text.codePoints().anyMatch(Character::isISOControl)) throw new IllegalArgumentException("Nom invalide.");
        return text;
    }

    private static String content(String value, int limit) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Texte obligatoire.");
        String text = value.strip();
        if (text.length() > limit) throw new IllegalArgumentException("Texte trop long (" + limit + " maximum).");
        return text;
    }
}
