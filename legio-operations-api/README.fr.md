<!-- À garder synchronisé avec README.md. -->

# Vues portables des services · Java 17

[English](README.md)

Ajoutez `io.fginc.legio:legio-operations-api` à la version du cluster et, en JPMS,
`requires io.fginc.legio.operations;`. Le module dépend uniquement de [legio-api](../legio-api/README.fr.md)
et du JDK. [Nuntius](../legio-nuntius/README.fr.md) l’apporte transitivement.

```java
import io.fginc.legio.api.Legio;
import io.fginc.legio.operations.BatchOperations;
import io.fginc.legio.operations.FileAccess;
import io.fginc.legio.operations.StreamingOperations;

class Rapport {
    static long compter(Legio client) throws Exception {
        return BatchOperations.on(client).count("prix", BatchOperations.Action.COUNT).count();
    }
}
```

- [`DurableTasks.on(client)`](../docs/reference/compute.fr.md#tâches-durables) soumet une tâche et retrouve son état et son résultat depuis un autre client.
- `BatchOperations.on(client)` lance les comptages, consulte les étapes et les résultats publiés, ou demande une annulation.
- `StreamingOperations.on(client)` relie deux topics texte et suit ou annule un flux.
- `FileAccess.on(client).files("docs")` ouvre une arborescence. `fileTrees()` en donne la liste sur la vue `FileAccess`.

Ces appels utilisent le moteur du membre choisi. Avec Nuntius, le serveur vérifie
la disponibilité du moteur et les droits à chaque requête. Le module contient aussi
les contrats de rapports et les formats échangés entre les lanceurs et le serveur.
Le [rendu](../legio-render/README.fr.md) reste une dépendance d’exécution facultative et demande Java 21.

Pour construire un plan Java sur un membre léger, utilisez les
[clients de soumission](../docs/reference/member-capabilities.fr.md#soumission-à-distance).
