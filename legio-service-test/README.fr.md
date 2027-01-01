<!-- À garder synchronisé avec README.md. -->

# Vérifier le contrat des services entre membres

[English](README.md)

Ce projet non publié fournit un écho de test à travers la SPI publique du membre.
Il ne dépend à la compilation que de `legio-core` et de son API transitive. Les membres
de production n’ont aucune dépendance vers ce projet.

## Essai à deux JVM

Depuis la racine du dépôt, avec le JDK 25, lancer

```sh
./gradlew :legio-core:moduleSmoke :legio-service-test:moduleSmoke
```

Le premier test utilise uniquement les JAR du cœur et de l’API. Il vérifie une écriture
et une lecture de map, puis le refus de démarrer si l’écho est demandé sans fournisseur.

Le [second test](src/smoke/ServiceSmoke.java) crée un cluster local isolé. Le membre
de données active le fournisseur. La JVM légère qui l’appelle a uniquement les deux
JAR de production. Elle découvre le service, lui envoie trois octets et vérifie leur
retour à l’identique. Elle écrit ensuite dans une map que relit le membre de données.
Le test échoue si la JVM appelante a chargé le module de test.

## Utilisation dans le test

Le fournisseur [Echo](src/main/java/io/fginc/legio/echo/Echo.java) implémente
[`MemberService`](../legio-core/src/main/java/io/fginc/legio/spi/MemberService.java).
Il est déclaré pour le chemin des classes dans `META-INF/services` et pour le chemin
des modules dans `module-info.java`. Aucun paquet du fournisseur n’est exporté.

Sur le membre qui exécutera l’écho, compléter la configuration du cluster.

```java
var echo = new ServiceDirectory.Capability("test.echo", 1);
builder.service(echo);
```

Le membre appelant peut se limiter à l’interface
[`ServiceDirectory`](../legio-core/src/main/java/io/fginc/legio/spi/ServiceDirectory.java).
Une fois l’annonce reçue, il sélectionne une cible dans sa vue locale.

```java
var echo = new ServiceDirectory.Capability("test.echo", 1);
var services = node.serviceDirectory();
var targets = services.targets(echo);
if (targets.isEmpty()) throw new IllegalStateException("Écho indisponible");
byte[] reply = services.request(targets.getFirst(), "echo", new byte[] {0, 1, -1}).join();
```

Une liste vide peut signaler une découverte encore incomplète. Le service peut aussi
s’arrêter entre la sélection et l’appel. Une erreur `ServiceDirectory.Refused` indique
que le gestionnaire n’a pas traité la demande. Une réponse perdue après envoi laisse
le résultat inconnu. Le client ne réessaie jamais automatiquement.

## Scénarios de panne

```sh
./gradlew :legio-service-test:check \
  :legio-core:test --tests '*ServiceRegistryTest' --tests '*MessageFormatsTest' \
  :legio-core:simTest --tests '*SimulatedServiceTest' -Dlegio.sim.seeds=30
```

Les [tests TCP](src/test/java/io/fginc/legio/echo/ServiceTest.java) couvrent notamment
l’activation sélective, l’isolation des instances et la fermeture pendant un appel.
La [simulation](../legio-core/src/test/java/io/fginc/legio/sim/SimulatedServiceTest.java)
redémarre le même membre, rejoue une annonce ancienne et vérifie le placement des maps.

## Vérifier séparément les moteurs Fichiers et Streaming

```sh
./gradlew :legio-service-test:filesSmoke :legio-service-test:streamSmoke
```

[Fichiers](src/smoke/FilesSmoke.java) et [Streaming](src/smoke/StreamSmoke.java)
démarrent chacun dans une JVM avec leurs dépendances. Les deux membres de chaque essai
appartiennent à des clusters distincts. Un seul active le service. Le premier essai
relit un fichier via `legio:` et vérifie la fermeture du système de fichiers.
Le second ajoute `legio-collections`, traite un fichier local et contrôle la sortie du flux dans un topic,
sans fournisseur NIO Legio ni moteur Dataset.

Pour réunir les deux moteurs, lancez `./gradlew :legio-service-test:interopSmoke`.
[Cet essai](src/smoke/EngineInterop.java) démarre trois membres dans une JVM avec
trois votants CP. A et B stockent les blocs. Seul C, membre léger, exécute le flux
avec checkpoints. Il lit un fichier via `legio:` et écrit dans un autre répertoire
du même cluster. Le test vérifie que chaque ligne apparaît une seule fois.

## Soumission sans moteur local

```sh
./gradlew :legio-service-test:submissionSmoke
```

[L’essai](src/smoke/SubmissionSmoke.java) utilise deux JVM et deux chemins de
modules. Le demandeur dispose uniquement de `io.fginc.legio.api`, `io.fginc.legio`,
`io.fginc.legio.collections`, `io.fginc.legio.dataset.client` et `io.fginc.legio.stream.client`. Il vérifie le comptage
suivi d’une map, une collecte ordonnée et la lecture d’un fichier `legio:`
vers un topic. Seule la JVM légère possède les moteurs et le fournisseur NIO.
