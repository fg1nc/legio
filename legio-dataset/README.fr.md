<!-- À garder synchronisé avec README.md. -->

# legio-dataset

[English](README.md)

Importez `io.fginc.legio.dataset.api.*` pour utiliser la façade locale. Voir les [dépendances par rôle](../docs/reference/member-capabilities.fr.md#façades-et-contrats).

Ajoutez `io.fginc.legio:legio-dataset` à la version du cœur sur le membre de calcul.
Cette dépendance apporte [legio-compute](../legio-compute/README.fr.md). L’appel
`service(Datasets.SERVICE)` active `dataset@1` et `compute@1` sur ce membre.

## Placer une étape

Installez le connecteur sur le membre qui prépare la lecture ou l’écriture
et sur les exécuteurs chargés de cette étape. Un membre Dataset peut ainsi
traiter les maps sans posséder les connecteurs. Une lecture et une écriture
fusionnées exigent les deux connecteurs sur le même membre. Après une
redistribution, chaque étape peut utiliser des exécuteurs différents.

Une source ou une destination personnalisée peut déclarer les contrats de
l’exécuteur dans `requirements()` et ceux du membre qui soumet le job dans
`localRequirements()`. Si le placement est impossible, le moteur refuse
le job avant d’appeler `prepare` sur la destination. Le plan capture la
configuration de la destination avant cet appel. Voir les [capacités des
connecteurs](../docs/reference/member-capabilities.fr.md#capacités-fournies-par-les-connecteurs).

## Compter une map sans stocker de partition

Démarrez deux membres A et B avec le cœur et son API. Une fois la réplication
prête, écrivez `a.map("prix").put("pomme", "3")`. Sur la même machine, si A et B
écoutent sur les ports 5701 et 5702 et utilisent le nom de cluster par défaut,
démarrez C avec le module Dataset.

```java
var config = LegioConfig.builder()
        .seeds("127.0.0.1:5701", "127.0.0.1:5702")
        .liteMember(true)
        .service(Datasets.SERVICE)
        .build();
try (var c = LegioNode.start(config)) {
    var prix = Datasets.on(c).fromMap("prix");
    System.out.println(prix.count());           // 1, sans inscription au registre
    System.out.println(prix.values().count());  // 1, avec un plan Dataset
}
```

Le [test à trois JVM](src/smoke/DatasetSmoke.java) crée les trois processus
et vérifie aussi la lecture après le départ de C. Un deuxième essai active le
registre et lance C et D dans la même JVM. Les deux JVM de stockage ajoutent `legio-raft` et votent sans
charger les JAR de calcul, de coordination ou de Dataset.

```shell
./gradlew :legio-dataset:moduleSmoke
```

## Demander le comptage à distance

Installez [`legio-dataset-client`](../legio-dataset-client/README.fr.md) sur le
demandeur, qui peut aussi soumettre des plans avec transformations, suivre
un job et retrouver une décision après une panne. En JPMS, déclarez
`requires io.fginc.legio.dataset.client;`. Le module moteur apporte ce client
par dépendance transitive.

```java
var client = new io.fginc.legio.dataset.client.DatasetClient(node.serviceDirectory());
long total = client.count("prix").join();
```

Le client choisit un exécuteur annoncé et disponible. Sans candidat, la
future échoue avec `No Dataset executor available`. L’adhésion au cluster
peut précéder l’annonce du service. L’application peut consulter
`node.serviceDirectory().targets(Datasets.SERVICE)` avant l’appel.

## Garanties de cette étape

- Le comptage direct d’une map stable lit une partition à la fois, par pages.
  Si le primaire ou sa génération change pendant la lecture, le moteur
  écarte le total partiel et relit la partition dans le délai de l’opération.
  Les écritures concurrentes peuvent modifier le résultat.
- `count()` et `countAsync()` sur une map sans transformation ni publication
  ne conservent ni plan ni résultat. En cas de perte du coordinateur, le
  demandeur peut relancer cette lecture. `countTracked()` garde le suivi du job.
- Les plans avec transformations, les échanges intermédiaires et les jobs
  suivis utilisent le moteur Dataset. Seuls les membres annonçant Dataset
  reçoivent ses tâches. Un membre équipé du seul module de calcul ne suffit pas.
- La reprise des actions ordinaires suivies reste liée aux primaires équipés
  du moteur. Pour une reprise indépendante du stockage, choisissez une des
  actions ci-dessous au moment de la soumission.

## Reprendre un job après la perte de C

Le module Dataset apporte aussi [legio-coordination](../legio-coordination/README.fr.md).
La reprise requiert des votants explicites et [`legio-raft`](../legio-raft/README.fr.md)
sur les quatre membres. Ajoutez-le au cœur sur A et B, qui stockent les données.
Dataset l’apporte à l’exécution sur C et D. Ces deux membres
activent Dataset et ne stockent aucune partition. A, B et D votent. Configurez
les quatre membres avant le premier démarrage, chacun avec son propre identifiant.

```java
var builder = LegioConfig.builder().nodeId(id).cpVoters("A", "B", "D");
if (id.equals("C") || id.equals("D")) {
    builder.liteMember(true).service(Datasets.SERVICE);
}
// Compléter la découverte et les ports comme pour le cluster de maps.
```

Une fois les votants réunis et la réplication prête, soumettez sur C.

```java
var job = Datasets.on(c).fromMap("prix").countRecoverable("prix-2026-12-25");
System.out.println(job.id());  // resume.prix-2026-12-25
```

L’appel retourne après réplication du plan au quorum des copies et validation
de la soumission par une majorité des votants. Si C disparaît, D retrouve le job
dans le registre et peut le reprendre sans intervention du demandeur. Pour lire
le résultat sur D, réutilisez la même clé et le même plan.

```java
var suivi = Datasets.on(d).fromMap("prix").countRecoverable("prix-2026-12-25");
long total = suivi.result().join();
var etat = Datasets.on(d).job(suivi.id()).orElseThrow();
System.out.println(etat.coordinator() + " / " + etat.mandate());
```

- `countRecoverable` et `collectRecoverable` acceptent une clé stable de 1 à 128
  lettres ASCII, chiffres, points, tirets ou tirets bas. Toute différence entre
  les plans sérialisés pour une même clé entraîne un refus. Après un délai
  dépassé à la soumission, réutilisez la clé pour lever le doute.
- Sans majorité, sans candidat ou sans plan valide, la reprise attend. Une
  nouvelle soumission sans configuration de votants est refusée. Le comptage
  direct et les maps gardent leurs propres règles de disponibilité.
- Utilisez des transformations pures et des sources relisibles. Les tâches
  peuvent être rejouées et les lectures d’une map ne constituent pas un
  instantané. Le mode ignore les caches locaux et ne fusionne pas les
  accumulateurs du demandeur. Il exclut `publishing` et les écritures externes.
- L’annulation de la future arrête uniquement l’attente locale. Les résultats
  validés, les plans et les clés de reprise sont conservés sans expiration
  automatique. Prévoyez leur stockage. Un plan écrit avant une interruption de
  la soumission peut rester sans décision. Le nettoyage ne le supprime que
  lorsqu’une décision permet d’exclure sa référence. La perte simultanée de toutes les JVM
  sans persistance des données et du registre sort du périmètre.

La [simulation](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedDatasetRecoveryTest.java)
déplace le plan, coupe C, laisse D terminer puis ramène C avec son ancien mandat.

```shell
./gradlew :legio-coordination:test :legio-core:simTest --tests '*SimulatedDatasetRecoveryTest'
```
