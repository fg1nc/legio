package io.fginc.legio.examples.rostra;

import io.fginc.legio.examples.rostra.Forum.User;
import java.util.List;

/// Optional demo accounts. All three use the same public operations as browser guests.
/// They never read other guests' private conversations.
final class Hosts {
    private final List<User> people;
    private long refreshed;

    Hosts(Forum forum) {
        User alba = forum.join("Alba", "2");
        User matteo = forum.join("Matteo", "3");
        User ines = forum.join("Inès", "4");
        people = List.of(alba, matteo, ines);
        forum.post(alba, "general", "On se retrouve où ce soir ?");
        forum.post(matteo, "general", "Je vote pour les quais !");
        forum.poll(ines, "general", "On se retrouve à quelle heure ?", List.of("18 h", "19 h", "20 h"));
        var messages = forum.state(alba, "general").messages();
        forum.react(matteo, "general", messages.getFirst().id(), "🎉");
        forum.react(ines, "general", messages.getFirst().id(), "👍");
        forum.vote(matteo, "general", messages.getLast().id(), 0);
        forum.vote(alba, "general", messages.getLast().id(), 1);
        forum.vote(ines, "general", messages.getLast().id(), 1);
        forum.post(
                matteo,
                "dev",
                "Ouvre un deuxième onglet avec un autre profil. Vos messages transitent par deux nœuds Legio différents.");
        forum.post(ines, "detente", "Un mot pour décrire ta journée ? Je commence : dolce vita ☀️");
    }

    List<String> ids() {
        return people.stream().map(User::id).toList();
    }

    synchronized void refresh(Forum forum) {
        long now = System.currentTimeMillis();
        if (now - refreshed > 12_000) {
            for (User user : people) forum.rename(user, user.name(), user.avatar());
            refreshed = now;
        }
    }

    void reply(Forum forum, User sender, String room) {
        for (User user : people) {
            if (room.equals("dm:" + user.id())) {
                String tip = switch (user.avatar()) {
                    case "2" -> "La flèche à côté de Messages privés ouvre un deuxième profil dans un nouvel onglet.";
                    case "3" -> "Clique sur un nœud du triangle pour changer de membre sans quitter la discussion.";
                    default -> "L’icône en forme de graphique sous les messages permet de lancer un sondage.";
                };
                forum.post(user, "dm:" + sender.id(), "Réponse automatique · " + tip);
            }
        }
    }
}
