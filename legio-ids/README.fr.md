<!-- À garder synchronisé avec README.md. -->

# Identifiants numériques 64 bits

[English](README.md)

`LongIds` donne des `long` positifs pour une clé numérique, par exemple une colonne
SQL `BIGINT`. Pour un identifiant texte triable par date approximative sans groupe
CP, le membre et Nuntius conservent `nextId()`.

## Utiliser le générateur

Ajoutez ce module Java 17 à l’application qui demande les identifiants.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio-ids:$legioVersion")
}
```

Le cluster doit fournir des [références atomiques CP](../legio-cp/README.fr.md#références-atomiques).
Pour un membre embarqué, démarrez par exemple trois membres avec `cpMemberCount(3)` et
`legio-cp` à l’exécution. Le serveur inclut déjà ce module. Une fois le groupe formé,
passez le membre ou le client à la même méthode Java.

```java
import io.fginc.legio.api.Legio;
import io.fginc.legio.ids.LongIds;

final class Commandes {
    private final LongIds ids;

    Commandes(Legio legio) {
        ids = LongIds.on(legio);
    }

    long nouveauNumero() {
        return ids.nextLong();
    }
}
```

Gardez une instance et partagez-la entre les threads. Chaque nouvelle instance qui
sert un premier identifiant réserve son propre bloc.

### Depuis Nuntius

Le client utilise la capacité `Capabilities.ATOMIC_REFERENCE` du serveur et un jeton
opérateur. L’application distante a besoin de `legio-nuntius` et de `legio-ids`.
Le serveur utilise ses routes de référence CP existantes. Gardez ce jeton dans un
service de confiance, il donne aussi des droits d’administration du cluster.

```java
try (var client = io.fginc.legio.nuntius.Nuntius.connect(
        "https://legio.example.org", System.getenv("LEGIO_HTTP_TOKEN"))) {
    var ids = io.fginc.legio.ids.LongIds.on(client);
    long numero = ids.nextLong();
}
```

## Garanties et limites

- **Unicité.** Toutes les instances du même cluster partagent une référence CP,
  `legio.long-ids.v1`. Réservez ce nom au générateur. Chaque instance lit la borne
  supérieure du dernier bloc puis la remplace sous condition. Un seul appelant gagne
  un bloc donné. Cette réservation tient lieu d’identité du générateur. Aucun numéro
  de machine à attribuer ou à recycler.
- **Ordre.** Les numéros augmentent strictement sur une même instance, dans l’ordre
  d’attribution. Avec deux instances, A peut produire 1, B produire 4 097 puis A
  produire 2. Un tri numérique entre instances ne donne donc pas la chronologie.
  La dérive ou le recul de l’horloge ne change aucun numéro.
- **Débit.** Chaque bloc de 4 096 valeurs coûte une lecture CP et un remplacement
  conditionnel si personne ne le réserve entre-temps. Les autres appels dans ce bloc
  sont locaux et sérialisés par instance. Aucune limite par milliseconde. Le coût
  réel dépend du débit du groupe CP et de la concurrence. Après 64 conflits
  consécutifs, l’appel lève `LegioException`. Une nouvelle tentative est possible.
- **Coupure.** Une instance peut finir le bloc déjà confirmé, même sans connexion.
  La réservation suivante exige une majorité. Si la réponse se perd, l’appel
  propage `UnknownOutcomeException` et ne distribue rien de cette tentative.
  Appelez de nouveau `nextLong()`. Des trous sont possibles.
- **Durée de vie.** Les valeurs vont de 1 à 9 223 372 036 854 775 807 inclus.
  Le dernier bloc est plus court. Quand la plage est épuisée, `nextLong()`
  lève `IllegalStateException` au lieu de revenir à zéro. Un processus qui s’arrête
  abandonne les valeurs non consommées de ses blocs. Ne clonez jamais une JVM
  contenant un bloc en cours.
- **Redémarrage.** L’unicité vaut tant que le groupe CP garde son état. Pour un
  arrêt complet, utilisez des [votants fixes avec persistance](../legio-coordination/README.fr.md#configurer-les-votants)
  et conservez leurs journaux Raft. La restauration des seules maps ne restitue pas
  cette référence. Effacer ou modifier la borne, repartir de journaux vides ou
  anciens ou utiliser un autre cluster expose à des doublons.

## Vérification

```bash
./gradlew :legio-ids:test :legio-server:test --tests '*LongIdsClusterTest'
```

Le test du serveur partage le générateur entre plusieurs threads sur deux
membres et un client Nuntius, fait reculer une horloge et redémarre les trois
votants avec leurs répertoires de données.
