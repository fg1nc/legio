<!-- À garder synchronisé avec README.md. -->

# legio-cp

[English](README.md)

Ce module fournit les sessions de coordination, les verrous à jeton, les sémaphores,
les compteurs et les références atomiques, les comptes à rebours, et les maps CP avec transactions sur plusieurs clés.
Le serveur et la console l’incluent. Pour un membre embarqué, ajoutez-le à
l’exécution avec la même version que le cœur. Il apporte
[`legio-raft`](../legio-raft/README.fr.md) à l’exécution.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-cp:$legioVersion")
}
```

## Première utilisation

1. Installez le module sur tous les votants et sur chaque membre qui appelle les
   structures, y compris les membres légers. Avec le remplacement automatique,
   chaque membre de données peut devenir votant.
2. Choisissez la même configuration sur chaque membre. Pour commencer, fixez
   `cpMemberCount(3)` et démarrez ensemble trois membres de données connectés.
   Pour une liste fixe, consultez [la configuration des votants](../legio-coordination/README.fr.md#configurer-les-votants).
3. Attendez la formation des groupes. Un appel comme
   `node.cp().atomicLong("commandes").incrementAndGet()` requiert une majorité.
   Les [exemples du mode CP](../docs/reference/cluster.fr.md#mode-cp-raft) détaillent le renouvellement
   des sessions, les jetons et les transactions.

`node.cp().enabled()` indique si Raft est configuré. Le suivi des groupes et la
réplication du registre interne `legio.engines` avec votants fixes sont disponibles
avec `legio-raft` seul en complément du cœur. En l’absence du fournisseur, un appel à une structure utilisateur
signale le module manquant. Les sessions restent fermées jusqu’au premier usage.

## Verrous

```java
FencedLock verrou = node.cp().lock("commandes");
try {
    long jeton = verrou.lockInterruptibly(); // une interruption quitte la file
    try {
        stockage.ecrire(commande, jeton);
    } finally {
        verrou.unlock();
    }
} catch (InterruptedException e) {
    // rien n’est tenu
}
```

`isLockedByCurrentThread()`, `getLockCount()` et `getFence()` répondent pour le thread appelant. Le groupe confirme la
possession : un verrou perdu avec la session n’est jamais annoncé comme tenu.

La [référence](../docs/reference/cluster.fr.md#possession-et-interruption-dun-verrou) détaille les réponses sans
possession, l’interruption simultanée à l’octroi et l’accès par HTTP.

## Compteurs atomiques

```java
CpAtomicLong stock = node.cp().atomicLong("stock");
stock.set(100);
long remplace = stock.getAndSet(80);                      // 100
long reste = stock.alterAndGet(n -> Math.max(0, n - 30)); // 50
stock.decrementAndGetAsync().thenAccept(n -> LOG.info("Reste {}", n));
```

Un changement confirmé est appliqué une seule fois, même si le leader tombe avant de répondre. Un
changement envoyé et resté sans réponse lève `UnknownOutcomeException` : relisez la valeur avant de
recommencer.

La fonction de `alter`, `alterAndGet` ou `getAndAlter` reste dans la JVM de l’appelant, qui lit la valeur
puis la remplace par `compareAndSet`. Elle peut donc tourner plusieurs fois et doit être sans effet de
bord. Aucune copie du groupe ne l’exécute.

La [référence](../docs/reference/cluster.fr.md#compteurs-atomiques) détaille le coût, les échecs, les
bornes des appels asynchrones et l’accès par HTTP.

## Permis des sémaphores

```java
CpSemaphore connexions = node.cp().semaphore("connexions");
connexions.init(10);
connexions.reducePermits(6);          // 4 à la fois, dès qu’assez sont rendus
connexions.increasePermits(6);        // ceux qui attendent repartent
int pris = connexions.drainPermits(); // prend ce qui est libre, sans attendre
connexions.release(pris);
```

Une réduction ne reprend rien à ceux qui tiennent un permis : `availablePermits()` passe sous 0, et les permis
rendus comblent d’abord ce manque. Un changement qui sortirait le total de 0 à `Integer.MAX_VALUE` est refusé.

La [référence](../docs/reference/cluster.fr.md#permis-des-sémaphores) détaille les bornes, les attentes, les échecs
et l’accès par HTTP.

## Références atomiques

```java
LegioReference<String> actif = node.atomicReference("tarif-actif");
boolean gagne = actif.compareAndSet(null, "2026-12"); // true pour un seul appelant
String remplace = actif.getAndSet("2027-01");         // "2026-12"
```

La valeur est un texte de 64 Kio au plus, ou un type métier avec un `Codec`. La comparaison porte sur les
octets encodés. Le même contrat sert aussi par Nuntius. La
[référence](../docs/reference/cluster.fr.md#références-atomiques) détaille `null`, les codecs et les échecs.

## Comptes à rebours

```java
LegioCountDownLatch chargements = node.countDownLatch("chargements-2026-12-31");
chargements.trySetCount(3);                                       // avant le départ des trois chargements
chargements.countDown();                                          // chaque chargement, une fois, quand il a fini
boolean complet = chargements.await(Duration.ofMinutes(5));       // false : il en manque
```

À zéro, tous ceux qui attendent repartent, sur tous les membres. Un autre tour peut alors s’ouvrir sous le même nom,
sans se mélanger au précédent. Le compte n’appartient à aucun membre : si l’un d’eux meurt avant de compter, seule la
limite de `await` termine l’attente. Le même contrat sert aussi par Nuntius. La
[référence](../docs/reference/cluster.fr.md#comptes-à-rebours) détaille les tours et les échecs.

## Maps CP

```java
CpMap<String, String> reglages = node.cp().map("reglages");
String present = reglages.putIfAbsent("jour-de-cloture", "5"); // null : cet appel a créé la clé
reglages.set("jour-de-cloture", "6");                          // sans rapporter l’ancienne valeur
reglages.delete("jour-de-cloture");
```

`putIfAbsent` est décidé par le groupe en une seule commande : parmi des appels concurrents, un seul crée la clé et les
autres reçoivent sa valeur. Si aucune réponse n’arrive, l’écriture lève `UnknownOutcomeException` : relisez la clé avant de recommencer.
La [référence](../docs/reference/cluster.fr.md#maps-cp-et-transactions) décrit aussi les transactions sur plusieurs clés.

## Groupes et reprise

Le fournisseur `MemberConsensus` enregistre `cp-structures` et `legio.cp.maps`
avant l’entrée dans le cluster. `legio-raft` assure les élections, la réplication,
le journal et les instantanés. Les machines à états du module interprètent les
commandes et les réponses. Les requêtes d’observation ne créent aucune session.

Le registre des moteurs garde sa propre machine à états, distincte des maps CP.
Son format change avec cette extraction. Démarrez un cluster neuf avec des
répertoires de données vierges. La reprise d’un registre de la version précédente
et les clusters à versions mixtes ne sont pas pris en charge.

## Vérification

```sh
./gradlew :legio-cp:check :legio-core:test --tests '*Cp*Test' --tests '*EngineRegistryTest'
./gradlew :legio-core:simTest --tests '*SimulatedCp*' --tests '*SimulatedDatasetRecoveryTest' --tests '*SimulatedStreamExactlyOnceTest'
./gradlew :legio-core:moduleSmoke :legio-dataset:moduleSmoke :legio-server:providerSmoke
```

Le scénario Dataset utilise des votants dont le module path contient seulement
`io.fginc.legio`, `io.fginc.legio.api` et `io.fginc.legio.raft`. Ils répliquent le registre sans charger `legio-cp`.
