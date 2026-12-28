# legio-compute

Ajoutez `io.fginc.legio:legio-compute` à la même version que `io.fginc.legio:legio` sur
chaque membre qui doit exécuter des tâches. Le moteur reste inactif tant que
l’application ne demande pas le service. [Dataset](../legio-dataset/README.md)
le demande automatiquement.

```java
var config = LegioConfig.builder().service(ClusterExecutor.SERVICE).build();
try (var node = LegioNode.start(config)) {
    Member worker = node.executor().submit(TaskContext::member).join();
    System.out.println(worker);
}
```

## Installation et activation

Avec le JAR installé, `node.compute().query(...)` analyse les filtres et projections
et choisit les agrégations. Les projections paginées s’exécutent sur l’appelant
et peuvent lire des membres de stockage seul. Pour les agrégations, installez
[`legio-query`](../legio-query/README.md) sur tous les membres de données.
`legio-compute` fournit déjà cette dépendance à l’exécution.
`node.applications()` donne accès aux classes de confiance. Déployez un ZIP ou un JAR
avec `node.applications().deployArchive(id, input)`. Installez aussi le module sur
les membres qui exécutent des processeurs déployés sur clé.

L’activation du service fournit `node.executor()` et `node.jobs()`.
Le registre des jobs démarre après l’entrée du membre dans le cluster.
Un job déjà admis peut publier son résultat pendant la maintenance.
Le membre refuse les nouvelles soumissions et les déploiements pendant cette phase.
Le mode passif interdit toute écriture, y compris dans le registre.

Le service `compute@1` possède les files d’attente, les tentatives et les
annulations de ce membre. `taskConcurrency` limite le nombre de tâches en
cours. Un membre `liteMember(true)` peut exécuter des tâches sans détenir de
partition. `submit` répartit le travail sur les exécuteurs annoncés et
`broadcast` envoie une tâche à chacun de ceux que l’appelant voit.

Par défaut, un membre qui active le calcul ou Dataset accepte les tâches.
Avec `LegioConfig.builder().computeWorker(false)`, il garde `executor()` et
Dataset pour soumettre, sans annoncer `compute@1` ni `dataset@1`. Il annonce
`compute-results@1` pour recevoir les résultats des tâches soumises. Ses
connecteurs locaux restent disponibles pour préparer les traitements.
La console lite utilise ce réglage. Avec `--data` ou `--lite-member=false`, elle exécute
aussi les tâches, ce qui permet de travailler sans serveur.

`submitToMember` rejette une cible qui ne propose pas le calcul. Sans exécuteur,
`broadcast` renvoie une map vide et `submit` attend un exécuteur jusqu’à
`operationTimeout` avant d’échouer. Dataset refuse une étape sans exécuteur
compatible. Aucun de ces appels ne se rabat sur la console lite.

`submitToKeyOwner` exige que le primaire exécute le calcul. Pour une agrégation,
le moteur préfère le primaire et peut lire les entrées par pages depuis un
autre membre. Les tâches Java restent soumises au filtre de désérialisation.

Les jobs nommés, les services singleton et les tâches planifiées utilisent
encore les primaires de leur registre. Pour ces usages, activez le calcul sur
tous les membres de données. Le [scénario de reprise par mandat](../docs/CAPACITES-DES-MEMBRES.md#qui-reprend-un-travail)
reste à réaliser.
