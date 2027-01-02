<!-- À garder synchronisé avec README.md. -->

# legio-batch

[English](README.md)

Ajoutez `io.fginc.legio:legio-batch` à la même version que Legio sur l’appelant et les
exécuteurs. Activez le [service de calcul](../legio-compute/README.fr.md) sur les membres
qui exécutent les paquets. La fonction et ses captures doivent être disponibles et autorisées sur chaque
membre. Pour du code applicatif, préférez une classe nommée comme celle-ci.

```java
package example;

import io.fginc.legio.batch.Batch;

public record Square() implements Batch.Function<Long> {
    @Override
    public Long apply(long index) {
        return index * index;
    }
}
```

Si le filtre Java est actif, déclarez précisément
`javaSerializationAllow("example.Square")` sur le constructeur de configuration
de chaque membre. Avec une lambda, autoriser uniquement la classe englobante
peut laisser la classe générée hors de la liste des autorisations.

```java
import io.fginc.legio.batch.Batch;

// Dans une méthode qui déclare InterruptedException et ExecutionException
var batch = new Batch<Long>(10, 110, new example.Square());
batch.run(node.executor(), result -> {
    switch (result) {
        case Batch.Value<Long> v -> System.out.println(v.index() + " = " + v.value());
        case Batch.Failure<Long> f -> System.err.println(f.index() + " " + f.type());
    }
});
```

La plage contient ici les 100 indices de 10 à 109. Les bornes doivent vérifier
`0 <= début < fin`. Le membre reçoit une copie de la fonction par paquet de
64 indices au plus. Les captures doivent être sérialisables. Utilisez des données
immuables et une graine dérivée de l’indice pour retrouver le résultat séquentiel :
`new SplittableRandom(graine.forIndex(indice))`, où `graine` est un `SimulationSeed`.
Deux simulations de graines voisines, 1 et 2 par exemple, donnent des tirages sans rapport. Avec `graine + indice`,
elles partageraient tous leurs tirages sauf ceux d’un indice.
La graine d’un indice reste la même d’une version de Legio à l’autre. Les tirages dépendent du JDK : utilisez le même
sur tous les membres. `nextGaussian`, par exemple, a changé dans le JDK 22. Préférez `StrictMath` à `Math` pour
obtenir le même résultat sur toutes les machines.
Un départ de membre peut provoquer un rejeu du paquet. Évitez les effets de bord.

La surcharge avec `node.executor()` est bloquante. Elle remet les résultats au consommateur dans l’ordre des indices
avant de soumettre le paquet suivant. La mémoire dépend de la taille d’un paquet
et des données conservées par le consommateur. Chaque réponse doit tenir dans
la limite de message du cluster.

Une valeur nulle est un succès. Une exception métier produit une erreur à son indice
et le calcul continue. Le message de l’exception est transmis à l’appelant, évitez
d’y inclure des secrets. Une erreur de transport ou de sérialisation peut interrompre
tout le lot. Une exception du consommateur arrête la lecture.

Pour annuler, interrompez le thread appelant, par exemple avec `Future.cancel(true)`
sur une tâche soumise à un `ExecutorService`. L’appelant demande l’annulation du
paquet actif. Les calculs longs doivent respecter les interruptions. Les résultats
déjà remis restent acquis. Il n’y a pas de reprise durable après perte de session.

## Distribution adaptative

Sur des membres équipés de la même version de `legio-compute`, passez le nœud
et les crédits à la surcharge adaptative de `run`.

```java
var credits = new Batch.Credits(4, 3L * 1024 * 1024, 512 * 1024);
var batch = new Batch<Long>(0, 1_000_000, new example.Square());
batch.run(node, credits, result -> {
    // Traiter chaque résultat à mesure de sa livraison, dans l’ordre des indices.
});
```

Dans cet exemple, chaque appel accepte au plus 4 paquets en attente et 3 Mio
de charge utile. Un paquet réserve la taille de sa requête sérialisée et 512 Kio
pour sa réponse. Les deux crédits restent réservés jusqu’à la consommation du
dernier résultat du paquet, même si sa réponse est arrivée en avance. La limite
exclut les en-têtes réseau, les allocations temporaires de sérialisation et les
objets décodés. Elle ne s’applique pas aux autres appels. Une requête trop
volumineuse est refusée avant envoi. Le membre rejette une réponse dépassant
sa réservation avant de la transmettre. Dans ces deux cas, le lot s’arrête.
Dimensionnez la réservation pour les sorties les plus grandes, erreurs comprises.

Le lot utilise les exécuteurs annoncés au démarrage. Chacun traite un seul
paquet de ce lot à la fois. Avant chaque affectation, le coordinateur vérifie
qu’un créneau est libre et que le [quota](../docs/guides/compute.fr.md#partager-les-créneaux-entre-applications)
de l’application n’est pas atteint. Cette indication instantanée peut changer si un autre
appel soumet du travail entre la vérification et l’envoi. Un membre saturé
est réévalué après une réponse ou après 25 ms si des crédits restent disponibles.
Si tous sont occupés, le lot attend. Il reste annulable par interruption.

Chaque membre commence avec huit indices au maximum. Une moyenne mobile du
temps aller-retour par indice vise 250 ms par paquet. La taille tient aussi
compte du volume de la réponse précédente. Elle peut au plus doubler à chaque
étape et reste comprise entre 1 et 4 096 indices. Un départ de membre ou une
erreur de communication interrompt ce mode ciblé et entraîne une demande
d’annulation des autres paquets. Les résultats déjà consommés restent acquis.

### Placer les paquets près des données

Si les données sont réparties en plages, indiquez le membre préféré pour
chacune. Ici, chaque bloc de 1 000 indices se trouve sur un membre, à tour de rôle.
`owners` est une liste de `Member` connue de l’application.

```java
java.util.function.LongFunction<Batch.Placement> placement = index -> {
    long block = index / 1_000;
    var owner = owners.get((int) (block % owners.size()));
    return new Batch.Placement(owner, (block + 1) * 1_000);
};
batch.run(node, credits, placement, result -> {
    // Consommer les résultats dans l’ordre des indices.
});
```

Le coordinateur appelle la fonction de placement une fois au début de chaque
plage, quelques plages avant d’en livrer les résultats. Elle reste sur l’appelant et peut consulter un catalogue local. La borne
exclusive doit dépasser l’indice demandé. Le dernier paquet s’arrête au plus
tard à la fin du lot. Pour lire par pages, utilisez
`batch.cursor(node, credits, 1000, placement)`.

Un membre libre prend la prochaine plage qui lui revient, puis une plage d’un
membre ayant le même nom d’hôte annoncé. À défaut, il aide à finir la première
plage en cours, même si ses données sont ailleurs. Aucun paquet en vol n’est dupliqué. Tous les exécuteurs
doivent donc pouvoir accéder aux données. Sans indication de placement,
l’ordre habituel des exécuteurs disponibles est conservé.

Les résultats sont livrés dans l’ordre des indices. Un paquet calculé en avance
garde donc ses crédits jusqu’à son tour, et le lot n’avance pas plus loin que ses
crédits. Prévoyez plus de paquets que de membres et des plages courtes, de l’ordre
de quelques paquets. Avec une très longue plage par membre, la plupart des paquets
sont calculés loin de leurs données. Mesure avec 1 ms par indice et 16 paquets de crédit :

| Indices par plage | Près des données, 2 membres | Près des données, 4 membres |
|---|---|---|
| 50 | 100 % | 99 % |
| 250 | 99 % | 97 % |
| 1 000 | 99 % | 89 % |
| 16 000 / nombre de membres | 62 % | 37 % |

## Lire les résultats par pages

```java
var batch = new Batch<Long>(0, 1_000_000, new example.Square());
var credits = new Batch.Credits(4, 3L * 1024 * 1024, 512 * 1024);
try (var cursor = batch.cursor(node, credits, 1000)) {
    System.out.println(cursor.jobId());
    for (var page = cursor.nextPage(); !page.isEmpty(); page = cursor.nextPage()) {
        cursor.estimatedRemaining().ifPresent(d -> System.out.println("Temps de lecture restant ≈ " + d));
        for (var result : page) {
            // Traiter chaque valeur ou erreur avant de passer à la suite.
        }
    }
    System.out.printf("%d indices livrés, %d erreurs%n", cursor.delivered(), cursor.errors());
}
```

`estimatedRemaining()` estime la durée des prochains appels à `nextPage()`, hors pauses
du lecteur. Elle multiplie les indices restants par le temps moyen par indice depuis la première
page : le temps passé dans `nextPage()` divisé par les indices livrés. Les pages servies
depuis la mémoire et celles qui attendent un paquet se compensent, quelle que soit la
taille des pages. Pour un lot régulier, elle reste à moins de 15 % du temps réel après
le premier dixième du lot. Un changement de rythme en cours de lot ne se reflète que
progressivement. Elle est absente avant la première mesure ou après une fermeture
anticipée, et vaut zéro une fois tous les résultats livrés.

Le premier appel à `nextPage()` lance le calcul. Un seul thread lit le curseur.
Chaque page immuable contient de 1 à 65 536 résultats selon la taille choisie.
Seule la dernière peut être plus courte. Une page vide signale la fin.
Les compteurs du curseur portent sur les pages rendues. Une erreur de transport
ferme le curseur sans livrer la page incomplète. Pour une sortie anticipée,
fermez le curseur. Pour interrompre une lecture bloquée, interrompez son thread.

Le curseur décode un paquet à la fois et garde les crédits du paquet entamé.
Entre deux lectures, seuls les paquets déjà soumis peuvent finir. La taille
des pages limite le nombre d’objets en plus du budget des paquets sérialisés.
Ne conservez pas les anciennes pages si vous souhaitez borner la mémoire.

Dans **Calculs → Tâches**, dans Observatory, sélectionnez le lot correspondant à `jobId()`.
Chaque membre indique les indices traités, les erreurs par index et le débit moyen
en indices par seconde de calcul, sérialisation comprise. Ces mesures portent sur
les paquets terminés sur le membre, qui peuvent précéder la lecture par le client.
Un échec de paquet apparaît dans les tâches. Chaque membre conserve au plus
64 lots pendant dix minutes après le dernier paquet comptabilisé.

Lancez `./gradlew demo -Pdemo=batch-monte-carlo` pour comparer un million de points
sur deux membres avec la référence séquentielle. La graine dépend de l’indice,
donc les frontières des pages et des paquets ne changent pas le résultat.

## Réduire les résultats dans un ordre reproductible

Pour un `Batch<Double>` nommé `tirages`, choisissez une seule des opérations suivantes.
Chaque appel exécute le lot.

```java
import io.fginc.legio.batch.BatchReduction;

double somme = BatchReduction.sum(tirages, node, credits);
long positifs = BatchReduction.fold(tirages, node, credits, 0L,
        (nombre, valeur) -> valeur > 0 ? nombre + 1 : nombre);
```

Le coordinateur applique la fonction de réduction dans l’ordre croissant des indices.
Avec des entrées et une fonction déterministes, changer le nombre de membres ou la taille
des paquets ne change donc pas le résultat. Un indice en échec interrompt la réduction
avec une `IllegalStateException` qui indique cet indice.

Pour conserver les petites contributions malgré des valeurs de signes opposés, `sum`
additionne exactement les valeurs binaires avec `BigDecimal` et arrondit une seule fois
vers `double`. Ce calcul coûte plus cher qu’une addition directe. Il refuse les valeurs
nulles ou non finies et signale tout dépassement final par une `ArithmeticException`.
L’application choisit la tolérance de comparaison avec sa référence.

## Enchaîner deux phases

`PhaseBarrier` lance la phase suivante une seule fois, quand toutes les valeurs de la phase en cours
sont enregistrées. Branchez la suite, puis lancez le lot avec `run`.

```java
import io.fginc.legio.batch.PhaseBarrier;

var carres = new java.util.HashMap<Long, Long>();
var phase = new PhaseBarrier(0, 100_000);
var suite = phase.completion().thenRunAsync(() -> agreger(carres), executor);
phase.run(new Batch<>(0, 100_000, new example.Square()), node, credits,
        valeur -> carres.put(valeur.index(), valeur.value()));
```

`run` est bloquant et enregistre les valeurs dans l’ordre des indices. Un indice en échec, un membre
perdu, une interruption ou une exception de l’enregistrement termine la phase en erreur : la suite ne
démarre pas et `suite` reçoit la cause. Une phase peut réunir plusieurs lots lancés en parallèle,
chacun sur ses indices. Si l’un échoue, les autres s’arrêtent à leur prochain résultat.

Avec un curseur, passez chaque résultat enregistré à `phase.accept(résultat)`, qui reconnaît les
erreurs, et appelez `phase.fail(erreur)` si la lecture lève une exception. La barrière vit dans la
mémoire du coordinateur : elle ne survit pas à son arrêt.

## Détacher un lot

Sur un membre qui dispose du service de calcul, préparez un identifiant et une
map dédiée, vide, sans expiration ni éviction. Conservez ces deux noms avant
l’appel, y compris si vous perdez la réponse.

```java
var credits = new Batch.Credits(2, 1_000_000, 100_000);
var job = new Batch<Long>(10, 110, new example.Square())
        .detached(credits, "carres-42-resultats")
        .readableBy("lecture")
        .controlledBy("operations");
var receipt = node.jobs().submitDetached("carres-42", job);
```

Après réception, le client peut quitter le cluster. Une nouvelle soumission
identique renvoie la même empreinte et la date d’acceptation initiale avec
`created() == false`. Elle ne donne aucun droit supplémentaire. Le registre de
`ClusterJobs` compare les bornes, la fonction et ses captures sérialisées, les
crédits, la map, la rétention et les droits triés par rôle. Toute différence
déclenche `JobRefusedException` avec le motif `CONFLICT` tant que le job existe.
Préférez une fonction nommée, immuable, dont la sérialisation est reproductible.

Sur le membre autorisé, une fois le job réussi, lisez les lignes par indice absolu.

```java
var jobs = node.jobs();
if (jobs.status("carres-42").state() == io.fginc.legio.ClusterJobs.State.SUCCEEDED) {
    var output = (io.fginc.legio.ClusterJobs.MapOutput) jobs.result("carres-42");
    var rows = node.<Long, Batch.Result<Long>>memberMap(output.name());
    System.out.println(rows.get(10L));
}
```

Le coordinateur exécute lui-même un paquet si tous les créneaux sont occupés
et qu’il n’a aucun paquet en vol. Un rejeu peut recalculer les mêmes indices.
Les crédits bornent les paquets en vol. La map conserve une ligne par indice,
erreurs comprises. Prévoyez la mémoire correspondante sur le cluster.
Les droits du job protègent la référence publiée. L’application doit protéger
la map séparément, ne jamais la partager entre lots et nettoyer les lignes après
usage, y compris en cas d’échec ou d’annulation. Le retrait du job ne les efface
pas. La perte de toutes les copies en mémoire reste hors garantie.

## Reprendre un lot sur un autre coordinateur

Pour une reprise à chaud, configurez les mêmes [votants fixes](../legio-coordination/README.fr.md)
sur tous les membres et activez le service sur tous les coordinateurs potentiels.

```java
builder.nodeId("A").cpVoters("A", "B", "C").service(Batch.COORDINATION);
```

Sur `legio-server`, `LEGIO_CP_VOTERS` règle les votants et active le service.

```sh
LEGIO_NODE_ID=A LEGIO_CP_VOTERS=A,B,C java -jar legio-server.jar
```

La classe calculée et ses dépendances doivent aussi se trouver sur chaque serveur.

Utilisez deux maps distinctes et réservées à ce lot, répliquées, sans éviction ni
expiration. L’application contrôle leur accès et leur nettoyage.

```java
var batch = new Batch<Long>(10, 100_000, new example.Square());
var credits = new Batch.Credits(4, 4_000_000, 500_000);
var job = batch.coordinated(credits, "calcul-42", "pages-42").readableBy("B");
var receipt = node.jobs().submitDetached("simulation-42", job);
```

La première étape de ClusterJobs fixe une identité par exécution. La seconde
acquiert un mandat dans le registre du service. Chaque segment contient au plus
256 résultats, moins si leur taille dépasse 4 Mio. Le coordinateur l’écrit d’un seul bloc,
désigné par son empreinte SHA-256, qui couvre aussi celle du segment précédent. Il attend la
confirmation du quorum de données, puis publie. Le registre Raft ne conserve
que l’empreinte du dernier segment, le prochain indice et l’identité de tentative.
Une décision compare le mandat et la révision. Si la réponse se perd, le
coordinateur relit la décision avant de poursuivre.

Après réattribution par ClusterJobs, le nouveau coordinateur reprend au premier
indice non validé. Deux tentatives simultanées peuvent calculer les mêmes indices, mais
une seule peut publier. L’autre laisse au plus des segments que rien ne désigne. Le lot les efface
à sa réussite.
Si un membre part avec un paquet, le lot recalcule la plage non validée sur les membres restants. Après
dix tentatives de suite sans nouveau segment, il s’arrête : la fonction fait peut-être tomber les
membres qui l’exécutent.
Seuls les segments de la chaîne validée alimentent la map de sortie, après la
dernière décision, après contrôle de leur empreinte. Cette copie est rejouable. Lisez la sortie après le statut
`SUCCEEDED`. La soumission `detached` reste disponible sans votants fixes.

Sans majorité Raft, aucune nouvelle racine ne peut être validée. Un segment
déjà lancé peut encore être écrit sans être publié. Si une copie manque, le lot attend
son retour et un avertissement le signale chaque minute dans les logs. Un segment perdu
ou altéré arrête le lot en le nommant.
Prévoyez la place pour les deux copies et les tentatives abandonnées. Videz
la map intermédiaire une fois le job terminé.
Un lot soumis par `Batch.coordinated` ne reprend pas après l’arrêt de tout le cluster.
Pour garder la décision, le code et les entrées sur disque, voyez la section suivante.

## Figer le code et les entrées

Un lot durable ne dépend plus des classes installées sur les membres ni du contenu
actuel de vos maps. `DurableBatches` copie d’abord les JAR et les maps lues, puis
accepte le lot. Le reçu est donné quand la décision est sur le disque d’une majorité
de votants.

Configurez chaque membre de données et chaque votant de la même façon, avec
[`legio-persistence`](../legio-persistence/README.fr.md). Un membre *lite* qui exécute des
calculs sans voter active seulement `Batch.COORDINATION`.

```java
builder.nodeId("A").cpVoters("A", "B", "C")
        .service(Batch.COORDINATION)
        .persistentMaps("risque-objets*", "risque-resultats*")
        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
        .topology(Topology.of("", "machine-1"));
```

Donnez à chaque votant le nom de sa machine, avec `topology` ou `LEGIO_HOST`. Pour un essai
sur un seul poste, déclarez trois noms. Cet essai ne protège pas d’une panne du poste.

La fonction reçoit les copies en second paramètre.

```java
public record Scenario(long graine) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) {
        var positions = sources.<String, Position>map("positions");
        // Calculer à partir de l’indice, de la graine et des positions figées.
        return positions.get("p1").montant() * (graine + index);
    }
}
```

```java
var batches = DurableBatches.on(node, "risque-objets");
var code = batches.freezeCode(Path.of("risque-7.jar"), Path.of("taux-2.3.jar"));
var positions = batches.freeze("positions/2026-12-24", "positions");
var credits = new Batch.Credits(4, 4_000_000, 500_000);
var cloture = new DurableBatch<>(0, 100_000, new Scenario(42), code, credits, "risque-resultats-24")
        .reading(positions)
        .readableBy("B");
var receipt = batches.submit("cloture-2026-12-24", cloture);
```

`node.jobs()` donne ensuite l’état et le résultat, comme pour un lot coordonné.
`batches.snapshot("positions/2026-12-24")` retrouve une copie depuis un autre membre.

| Élément | Ce qui est figé |
|---|---|
| Code | Classes, ressources et `META-INF/services` des JAR, 64 Mio au plus une fois décompressés. Fournissez aussi les dépendances, sans Legio. |
| Paramètres | La fonction et ses captures, copiées à la soumission. |
| Entrées | Une copie nommée de chaque map lue. Un nom désigne toujours les mêmes données. |
| Formats | Les types enregistrés, les `TypeSerializer` présents dans les JAR et le réglage de sérialisation Java. |

Le code figé voit le JDK, les API de Legio et ses propres JAR, rien d’autre. Une classe
oubliée est nommée dans l’erreur, même si le membre en possède une version.
Arrêtez les écritures dans la map pendant `freeze`. La date et l’auteur de chaque entrée sont
comparés avant et après la copie : toute écriture entraîne un refus, même si elle remet la même
valeur. Une map vide ou chiffrée est refusée aussi.

**Refus avant acceptation.** `freeze`, `freezeCode` et `submit` interrogent chaque
membre. Un votant absent, une map non persistante, `persistenceSync` différent de
`ALWAYS`, `backupCount` à 0, une expiration, une éviction, un chiffrement ou un
`MapStore` entraînent un refus qui nomme le membre et la cause. Il en va de même d’une machine
non déclarée, de deux votants sur la même machine et d’un membre dont la version de Legio ou
la version majeure de Java diffère de celle du membre qui soumet. `submit` relit aussi
toutes les entrées copiées avec les classes figées. Legio se fie aux noms de machine déclarés.

**Avant chaque publication.** Un segment n’est publié qu’une fois sur le disque de deux membres.
Un membre qui redémarre pendant le lot est de nouveau interrogé avant la publication suivante.
S’il ne garde plus ses données sur disque, le lot s’arrête en le nommant. Rétablissez sa
configuration, retirez le job et renvoyez la même demande.

**Objet absent ou altéré.** Le code et les copies sont vérifiés par empreinte à la
soumission puis à chaque tentative, les segments à la lecture. Un objet manquant arrête le lot avec son nom, sans
repli sur une autre version. Restaurez-le, retirez le job avec `node.jobs().remove(id)`,
puis renvoyez la même demande. Le calcul reprend après le dernier segment validé.

**Arrêt de tout le cluster.** Relancez les membres : le lot repart seul après le dernier segment
validé, dès que les maps persistantes sont servies. Voyez
[Reprendre, restaurer et nettoyer](#reprendre-restaurer-et-nettoyer).

**Mise à jour.** Un lot se termine avec la version de Legio et la version majeure de Java de son
acceptation. Après une mise à jour, la même demande est refusée tant que le lot n’est pas fini.
Relancez l’ancienne version pour le finir, ou soumettez-le sous un autre identifiant. Terminez
donc les lots durables avant de mettre à jour le cluster.

Les résultats sont écrits par segment pendant le calcul, puis ligne par ligne dans la sortie,
32 à la fois. Cette dernière copie attend le disque pour chaque ligne et prend l’essentiel
du temps d’écriture. Donnez à chaque lot sa propre map de sortie et préférez des résultats en types
du JDK, lisibles sans le code figé. Les objets figés et les pages intermédiaires restent en mémoire
et sur disque jusqu’au [nettoyage](#nettoyer).

Lancez `./gradlew demo -Pdemo=durable-batch` pour figer une clôture, modifier sa map
source, arrêter les trois membres et retrouver le même reçu.

## Lancer sans application Java

`legio-server` accepte un lot durable [en ligne de commande](../legio-cli/README.fr.md#lancer-un-lot-durable),
par HTTP, avec Nuntius ou avec le client Python. Les serveurs n’ont pas à connaître votre classe.
Compilez-la avec `legio-batch`, puis emballez-la dans un JAR sans Legio.

```java
public record Scenario(long graine) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) {
        long montant = Long.parseLong(sources.<String, String>map("positions").get("p1"));
        return montant * (graine + index);
    }
}
```

La classe est un `record`. Chaque composant reçoit le texte de l’option `param.` du même nom. Les types
acceptés sont `String`, `int`, `long`, `double`, `BigDecimal` et `boolean`. Un paramètre inconnu, absent
ou illisible est refusé en le nommant.

Chaque lecture d’une copie passe par le réseau. Si tous les indices lisent les mêmes données, gardez-les
en mémoire. Un `record` n’a pas de champ pour cela : il implémente alors
`Supplier<DurableBatch.Function<Long>>` et rend une classe avec un champ `transient`.
[La démonstration](../legio-examples/src/payload/java/sample/Scenario.java) en donne un exemple complet.

Sur chaque serveur, déclarez les votants, la machine, les maps persistantes et un jeton opérateur.

```sh
export LEGIO_NODE_ID=A LEGIO_HOST=machine-1 LEGIO_CP_VOTERS=A,B,C
export LEGIO_DATA_DIR=/var/lib/legio LEGIO_PERSISTENCE_SYNC=always
export LEGIO_PERSISTENT_MAPS='durable-objects*,resultats*'
export LEGIO_HTTP_TOKEN_FILE=/run/secrets/legio-token
```

| CLI | HTTP avec le jeton opérateur |
|---|---|
| `batch freeze positions as=positions/v1` | `POST /batches/freeze`, formulaire `map` et `name` |
| `batch submit …`, envoi des JAR | `POST /batches/code`, le JAR dans le corps, rend `code` |
| `batch submit …`, demande | `POST /batches/submit`, formulaire décrit dans [le contrat](../clients/openapi.yaml) |

```sh
code=$(curl -sf -H "Authorization: Bearer $LEGIO_TOKEN" --data-binary @calcul.jar \
  "$LEGIO_SERVER/batches/code" | jq -r .code)
curl -sf -H "Authorization: Bearer $LEGIO_TOKEN" "$LEGIO_SERVER/batches/submit" \
  -d id=cloture-42 -d class=exemple.Scenario -d from=0 -d to=100000 -d output=resultats-42 \
  -d "code=$code" -d param.graine=42 -d source=positions/2026-12-24
```

Le code envoyé s’exécute dans les serveurs avec leurs droits. Réservez le jeton opérateur aux
personnes autorisées à y déployer du code.

| Réponse | Cause |
|---|---|
| 400 | Classe, paramètre, plage ou JAR refusé |
| 403 | Jeton opérateur absent |
| 404 | JAR ou copie absent, à envoyer de nouveau |
| 409 | Identifiant ou nom de copie déjà pris par un autre contenu |
| 503 | Votant absent, map non persistante ou réglage manquant, nommé dans la réponse |
| 504 | Issue inconnue. Renvoyez la même demande |

Lancez `./gradlew demo -Pdemo=durable-command` pour envoyer un JAR à trois serveurs, les tuer en plein
calcul, puis obtenir tous les résultats avec la même commande.

## Suivre un lot et mesurer le risque

La console et `legio batch status` répondent à deux questions : **qu’est-ce qui est déjà à l’abri**, et **que coûterait
un arrêt maintenant** ?

```text
cloture-42  RUNNING on B, attempt 2
  saved       61 440 of 100 000 (61 %)   on two disks, survives a full stop
  at risk     180                        computed, not saved yet: recomputed if B stops
  failed      12                         the function threw, kept as rows
  redone      up to 436                  computed again after an interruption
  protection  2 copies, 2 of 3 voters (C absent): no further loss tolerated
```

| Ligne | Sens |
|---|---|
| `saved` | Résultats écrits sur deux disques, échecs compris. Un arrêt complet ne les perd pas |
| `at risk` | Résultats calculés mais encore en mémoire. Ils seront recalculés si leur membre s’arrête. `unknown` si ce membre ne répond pas |
| `failed` | Indices dont votre fonction a levé une exception. L’erreur est gardée à la place de la valeur |
| `redone` | Indices calculés une seconde fois après une interruption, au plus |
| `written` | Une fois tous les indices enregistrés, lignes déjà copiées dans la map de sortie |
| `protection` | Nombre de pannes que les lots supportent encore |

La protection a trois niveaux.

| Console | `margin` en JSON | Sens |
|---|---|---|
| Protégé | `PROTECTED` | Une machine peut s’arrêter, les lots continuent |
| Sans marge | `NO_MARGIN` | Les lots continuent, mais une panne de plus les met en attente |
| En attente | `WAITING` | Trop de machines manquent pour enregistrer. Ce qui est enregistré reste |

La même vue existe en Java et en Nuntius avec `DetachedBatches.on(client).durableProgress(id)`, en HTTP avec
`GET /batches/status?id=cloture-42` et en Python avec `durable_progress("cloture-42")`. Il faut le droit de lire le
lot. Dans la console web, l’onglet **Calculs → Lots** montre à l’opérateur tous les lots durables, sans valeur ni texte
d’erreur.

Pour être prévenu sans regarder l’écran, voir les [deux alertes prêtes à copier](../docs/guides/metrics-grafana.fr.md#surveiller-les-lots-durables).

## Reprendre, restaurer et nettoyer

Cette section concerne les lots acceptés par `DurableBatches`.

### Après un arrêt complet

Vous n’avez rien à renvoyer. Au retour des membres, chaque lot retrouve l’état que vous lui aviez donné.

| Avant l’arrêt | Au retour |
|---|---|
| En cours ou en attente | Il repart après le dernier segment validé, avec les mêmes droits et le même UUID d’exécution, sans second événement `submitted` |
| En pause | Il revient en pause et attend `RESUME`, sous le même UUID |
| En échec | Il repart sous le même UUID, qui recevra donc une seconde issue. La cause de l’échec a pu disparaître avec le redémarrage |
| Annulé ou retiré avec `jobs().remove(id)` | Il ne revient pas. La même demande le fait continuer sous un nouvel UUID |
| Terminé | Ses résultats sont dans la map de sortie. Son job n’est pas recréé. La même demande le recrée sous un nouvel UUID et recopie les résultats |

Les maps persistantes attendent le retour de tous les membres de données, au plus
`persistenceRecoveryTimeout` (5 min). Si des partitions manquent encore, les lots attendent, avec un avertissement
dans les logs. Si un objet figé manque, l’avertissement le nomme. Restaurez-le puis appelez `DurableBatches.resume(node)`.

Une pause, une annulation ou un retrait est écrit sur disque avant de prendre effet. Le membre qui le
demande doit donc avoir le service `Batch.COORDINATION`. Si l’écriture échoue, le lot ne change pas.

### Sur des machines vierges

La sauvegarde des maps suffit : elle contient aussi une copie de chaque décision. Ajoutez
[`legio-backup`](../legio-backup/README.fr.md) au membre qui sauvegarde. Un lot en cours attend pendant la copie,
puis continue.

```java
node.backupMaps(Path.of("/sauvegardes/soir"));
```

Pour repartir de cette sauvegarde :

1. Arrêtez l’ancien cluster s’il tourne encore. Rien n’empêcherait les deux de calculer le même lot.
2. Démarrez des membres avec des répertoires vides et la même configuration : nombre de partitions, maps
   persistantes, `cpVoters`, version de Legio et version majeure de Java. Gardez les mêmes `nodeId`. Les droits sur les lots leur sont attachés.
3. Attendez que tous les membres se voient, puis restaurez et reprenez depuis un seul membre.

```java
node.restoreMaps(Path.of("/sauvegardes/soir"));
List<String> repartis = DurableBatches.on(node, "risque-objets").recover();
```

Le calcul reprend au dernier segment présent dans la sauvegarde. Sans application Java, renvoyez la demande de
chaque lot inachevé à la place de `recover()`. Vérifiez vos sauvegardes en déroulant ces trois
étapes sur des machines d’essai.

**Une seule machine perdue.** Remplacez-la par une machine vide qui porte le même `nodeId`, pendant que les
autres tournent. Elle reçoit ses copies et les lots continuent.

Si tout le cluster est arrêté, démarrez la machine vide avec les autres, toujours avec le même `nodeId`. Les lots
reprennent une fois toutes les machines revenues.

Elle ne retrouve **pas** son vote : les deux autres votants deviennent tous deux indispensables. Pour revenir à trois
votants, sauvegardez puis suivez les étapes ci-dessus.

### Nettoyer

Legio garde tout ce qu’un lot connu utilise, même terminé. Deux appels libèrent la place.

```java
batches.forget("cloture-2026-12-24");
List<String> effaces = batches.clean(Duration.ofDays(7));
```

- `forget` efface le job, la décision et les pages intermédiaires d’un lot terminé, en échec, annulé ou retiré. Il est réservé au
  membre qui a soumis le lot et à ses `controlledBy`. L’identifiant redevient libre.
- `clean` efface le code et les copies qu’aucun lot connu ni aucun workflow n’utilise et que personne n’a figés ni soumis depuis la durée
  donnée, une heure au moins. Il peut tourner pendant les calculs. Choisissez une durée plus longue que l’attente
  entre `freeze` et `submit` dans votre application.

La map de sortie appartient à votre application. Aucun de ces appels n’y touche.

Lancez `./gradlew demo -Pdemo=batch-recovery` pour voir une clôture reprendre après un arrêt, puis sur
trois membres sans données.

## Enchaîner des lots depuis un module de Legio

Cette section s’adresse aux développeurs de Legio. Le paquet `io.fginc.legio.batch.protocol` n’est exporté que vers
`io.fginc.legio.workflow` : ce n’est pas une API pour les applications.

`ParentBatches.on(node, "risque-objets", "cloture-2026-12-24", "io.fginc.legio.workflow")` ouvre les lots d’un parent.

| Besoin | Règle |
|---|---|
| Droits | Les lots appartiennent au nom du parent. Tout membre qui reprend ce nom peut les suivre, les annuler et les oublier. Il n’obtient aucun droit sur les autres lots, et aucun membre n’en obtient sur ceux-ci |
| Annulation | Elle tient même sans job : après un arrêt complet, ou avant une soumission tardive. Appelée sur un lot en échec, elle rend `false` mais l’empêche de repartir après un arrêt complet |
| Publication | `publish` fige une map sous un nom du parent. La première copie nommée gagne, les autres appels reçoivent la même. Donner zéro entrée publie une copie vide, lisible comme une autre. `publishValues` fait de même avec les seules valeurs d’un lot : un indice en échec n’y a pas d’entrée |
| Définition | `define` garde sur disque les octets qui décrivent le parent, après avoir contrôlé tout le cluster. `definition` les relit |
| Entrées et sortie | `submit(id, lot, copies)` donne à chaque copie le nom sous lequel la fonction la lit : deux copies d’une même map sont alors possibles. `output(id)` réserve une map de sortie sous le préfixe des objets |
| Calcul qui n’est pas un lot | `attempt(id)` donne un numéro que personne d’autre n’a, même après un arrêt complet. `rows(id, numéro)` est la map de cette tentative seule. `publish` retient la première complète, `expose` la recopie dans `output(id)` et `discard` vide les maps des tentatives |
| Votant absent | `submit` et `publish` continuent sans lui, car le parent est déjà accepté. Seul `define` exige tous les votants |
| Nettoyage | `clean` garde ce que `keep` et `publish` ont nommé, jusqu’à `release` ou `forgotten` |
| Inscription | Le premier `define` ou `keep` inscrit le parent sous un nom au hasard, donné par `registration`. Mettez-le dans les identifiants et les noms publiés, et écrivez par `under(nom)` : une fois l’inscription finie, une écriture tardive est défaite puis refusée. Après une écriture faite ailleurs pour le parent, demandez `lasts` |
| Effacement | `end` demande la fin de l’inscription. Vérifiez alors que personne n’a besoin du parent, puis décidez par `ended`, ou renoncez par `reopen`. Ensuite, `erase` chaque calcul et terminez par `forgotten`. Chaque appel se répète sans risque. Après un arrêt, tout membre recommence depuis `end` |
| Reprise d’un lot | `resume(id)` rend un job à un lot accepté qui n’en a plus, même s’il vient d’une sauvegarde |
| Indices en échec | `child(id).failed()` donne leur nombre exact, même après un arrêt complet, et `failure(id)` montre l’un d’eux. Le lot réussit toujours : le parent décide |
| Code figé | Il voit en plus les paquets de Legio nommés à l’ouverture, un par un, sans leurs sous-paquets. Ils font partie de la définition du lot |

Deux membres peuvent agir en même temps pour le même parent sans rien corrompre, mais rien ici ne les départage :
le parent choisit qui le conduit.

## Piloter depuis une autre JVM

Accordez au membre qui sert HTTP le droit de lecture (`readableBy`) ou de
contrôle (`controlledBy`) à la soumission. Sur ce serveur, configurez un jeton
opérateur ou des droits par identifiant exact dans `LEGIO_HTTP_CLIENTS`,
par exemple `analyste:<jeton>:batch-read=run` et
`pilote:<autre-jeton>:batch-control=run` sur deux lignes. Utilisez des jetons
distincts d’au moins 16 caractères et HTTPS. Le contrôle comprend la lecture.
Ces droits ne donnent pas accès aux maps brutes. Utilisez un ID unique par lot.

```java
try (var client = io.fginc.legio.nuntius.Nuntius.connect(uri, token)) {
    var compute = io.fginc.legio.operations.DetachedBatches.on(client);
    var view = compute.batch("run");
    if (view.state().equals("SUCCEEDED")) {
        for (long i = view.start(); i < view.end(); ) {
            var rows = compute.batchPage("run", view.revision(), i, 100);
            rows.forEach(System.out::println);
            i += rows.size();
        }
    } else if (view.state().equals("RUNNING")) {
        compute.controlBatch("run", view.revision(), io.fginc.legio.operations.DetachedBatches.BatchAction.PAUSE);
    }
}
```

| CLI | HTTP avec jeton Bearer |
|---|---|
| `batch open run` | `GET /batches/open?id=run` |
| `batch page run REV 5 100` | `GET /batches/page?id=run&revision=REV&index=5&limit=100` |
| `batch pause run REV` | `POST /batches/pause?id=run&revision=REV` |
| `batch resume run REV` | `POST /batches/resume?id=run&revision=REV` |
| `batch cancel run REV` | `POST /batches/cancel?id=run&revision=REV` |

Remplacez REV par la révision opaque reçue à l’ouverture. Après un conflit
HTTP 409 ou une réponse perdue, relisez le lot avant toute nouvelle décision.
Les 32 dernières commandes enregistrent l’heure, le membre et l’action.
La pause est coopérative. Une ancienne tentative peut encore terminer des
opérations en vol. La reprise rejoue l’étape interrompue, depuis le dernier
segment validé pour un lot coordonné. Les fonctions doivent tolérer le rejeu.
Les pages de 1 à 256 résultats utilisent les indices absolus et une projection
textuelle des valeurs. Une erreur métier conserve son type et son message.
