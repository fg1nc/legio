<!-- À garder synchronisé avec README.md. -->

# legio-compute

[English](README.md)

Ajoutez `io.fginc.legio:legio-compute` à la même version que `io.fginc.legio:legio` sur
chaque membre qui doit exécuter des tâches. Le moteur reste inactif tant que
l’application ne demande pas le service. [Dataset](../legio-dataset/README.fr.md)
le demande automatiquement.

```java
var config = LegioConfig.builder().service(ClusterExecutor.SERVICE).build();
try (var node = LegioNode.start(config)) {
    Member worker = node.executor().submit(TaskContext::member).join();
    System.out.println(worker);
}
```

Pour retrouver et libérer le résultat depuis une autre application, utilisez
[`DurableTasks.on(client)`](../docs/reference/compute.fr.md#tâches-durables) avec un identifiant stable.

## Priorités, délais et débit de soumission

Partagez une instance de `io.fginc.legio.compute.protocol.SubmissionQueue` entre les
producteurs d’une même application sur le membre soumetteur. Par exemple, pour garder
au plus 500 tâches en attente et envoyer au plus 20 tâches par seconde glissante :

```java
try (var queue = new SubmissionQueue(node.executor(), 500, 20, Duration.ofSeconds(1))) {
    var later = queue.submit(TaskContext::member, 1, Duration.ofMillis(200));
    var urgent = queue.submit(TaskContext::member, 10, Duration.ZERO);
    CompletableFuture.allOf(later, urgent).join();
}
```

La plus grande priorité passe en premier parmi les tâches prêtes. À priorité égale,
l’ordre de soumission prévaut. La file ne préempte pas un appel déjà envoyé. Chaque sélection ajoute
un point aux tâches encore en file, y compris les tâches différées. Une tâche de fond
peut ainsi rattraper les nouvelles tâches prioritaires. Le délai minimal court
dès la mise en file et ne réserve aucun créneau sur les membres de calcul.

La limite compte les tentatives de soumission, y compris les refus. Chaque instance
a son propre budget, indépendant des quotas du worker. Les appels directs à
`node.executor()` ne consomment pas ce budget. Une file pleine ou fermée lève
`RejectedExecutionException`. Si l’envoi d’une tâche échoue, même sur une `Error` comme
le `StackOverflowError` d’une tâche trop imbriquée pour être sérialisée, seul son résultat
échoue et la file envoie les suivantes. Fermer la file annule les tâches encore en attente.
La file reste en mémoire et ne survit pas à un redémarrage du soumetteur.

Avec l’exécuteur du membre, ajouter, sélectionner ou retirer une tâche coûte un temps
logarithmique en nombre de tâches en attente. Si plusieurs délais expirent ensemble,
la sélection déplace d’abord toutes les tâches devenues prêtes, au même coût par tâche.
Annuler une tâche en attente libère immédiatement sa place et la file cesse de retenir
les données qu’elle capture. Une continuation de l’annulation peut réutiliser cette place.

Pour dimensionner la file, un essai sur 200 000 tâches différées sans capture avec
`node.executor()` a donné environ 280 octets par tâche en attente, soit 53 Mio au total
(JDK 25, Serial GC, tas de 512 Mio, mesure après collecte). Ajoutez la mémoire des
données capturées et des continuations de l’application. La consommation dépend de la JVM
et de l’exécuteur.

Une tâche peut aussi envoyer ses sous-tâches par une file créée avec `task.legio().executor()`.
La file relève le payeur au moment de `submit` : mises en file depuis le fil de la tâche, les
sous-tâches comptent pour le soumetteur initial, comme avec `executor().submit`, même si la file
les envoie depuis son propre fil. Attendre leur résultat avec `get()` ou `join()` rend le créneau
de la tâche pendant l’attente.

## Installation et activation

Avec le JAR installé, `node.compute().query(...)` analyse les filtres et projections
et choisit les agrégations. Les projections paginées s’exécutent sur l’appelant
et peuvent lire des membres de stockage seul. Pour les agrégations, installez
[`legio-query`](../legio-query/README.fr.md) sur tous les membres de données.
`legio-compute` fournit déjà cette dépendance à l’exécution.
`node.applications()` donne accès aux classes de confiance. Déployez un ZIP ou un JAR
avec `node.applications().deployArchive(id, input)`. Installez aussi le module sur
les membres qui exécutent des processeurs déployés sur clé.

L’activation du service fournit `node.executor()` et `node.jobs()`, dont les
[tâches différées et périodiques](../docs/reference/compute.fr.md#tâches-différées-et-périodiques).
Le registre des jobs démarre après l’entrée du membre dans le cluster.
Un job déjà admis peut publier son résultat pendant la maintenance.
Le membre refuse les nouvelles soumissions et les déploiements pendant cette phase.
Le mode passif interdit toute écriture, y compris dans le registre.

Le service `compute@1` possède les files d’attente, les tentatives et les
annulations de ce membre. `taskConcurrency` limite le nombre de tâches en
cours. Un membre `liteMember(true)` peut exécuter des tâches sans détenir de
partition. `submit` répartit le travail sur les exécuteurs annoncés et
`broadcast` envoie une tâche à chacun de ceux que l’appelant voit.

Les membres qui annoncent `compute.payer@1` acceptent l’identité du donneur d’ordre
initial pour les tâches déléguées et les demandes de capacité. Les autres appliquent
leur limite globale. Vérifiez que tous les exécutants annoncent cette capacité avant
de compter sur les quotas par application.

Par défaut, un membre qui active le calcul ou Dataset accepte les tâches.
Avec `LegioConfig.builder().computeWorker(false)`, il garde `executor()` et
Dataset pour soumettre, sans annoncer `compute@1` ni `dataset@1`. Il annonce
`compute-results@1` pour recevoir les résultats des tâches soumises. Ses
connecteurs locaux restent disponibles pour préparer les traitements.
La console lite utilise ce réglage. Avec `--data` ou `--lite-member=false`, elle exécute
aussi les tâches, ce qui permet de travailler sans serveur.

`submitToMembers` envoie la tâche une fois à chaque membre d’une collection, ou à
chaque exécuteur qu’un sélecteur retient d’après ses attributs, sa topologie ou son rôle :

```java
var tailles = node.executor().submitToMembers(
        info -> "tarification".equals(info.attributes().get("role")),
        ctx -> ctx.map("prix").localKeySet().size());
```

Le choix est fait une fois, à l’appel. Chaque membre a son propre future : une
`UnknownOutcomeException` signale une tâche qui a pu s’exécuter, une `LegioException`
simple une tâche qui n’a jamais démarré. Voir les
[cas détaillés](../docs/reference/compute.fr.md#exécuter-une-tâche-sur-un-groupe-de-membres),
y compris ce que Nuntius permet.

`submitToMember` rejette une cible qui ne propose pas le calcul. Sans exécuteur,
`broadcast` et `submitToMembers` avec un sélecteur renvoient une map vide. `submit`
attend un exécuteur jusqu’à `operationTimeout` avant d’échouer. Dataset refuse une étape sans exécuteur
compatible. Aucun de ces appels ne se rabat sur la console lite.

`submitToKeyOwner` exige que le primaire exécute le calcul. Pour une agrégation,
le moteur préfère le primaire et peut lire les entrées par pages depuis un
autre membre. Les tâches Java restent soumises au filtre de désérialisation.

Les jobs nommés, les services singleton et les tâches planifiées utilisent
encore les primaires de leur registre. Pour ces usages, activez le calcul sur
tous les membres de données. Le [scénario de reprise par mandat](../docs/reference/member-capabilities.fr.md#qui-reprend-un-travail)
reste à réaliser.
