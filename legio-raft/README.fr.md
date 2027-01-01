<!-- À garder synchronisé avec README.md. -->

# legio-raft

[English](README.md)

Ce module réplique des décisions entre les votants d’un cluster. Il gère la
formation des groupes, les élections, les lectures linéarisables, le journal et
les instantanés. Il fournit aussi le registre privé des moteurs avec votants fixes.

## Choisir les dépendances

| Rôle du membre embarqué | Dépendances à ajouter au cœur |
|---|---|
| Stockage de maps sans configuration CP | Aucune |
| Membre configuré avec `cpVoters` ou `cpMemberCount` positif | `legio-raft` |
| Votant ou appelant des structures CP | [`legio-cp`](../legio-cp/README.fr.md), qui apporte `legio-raft` |
| Exécution Dataset ou Streaming | Le moteur apporte `legio-raft` via [`legio-coordination`](../legio-coordination/README.fr.md) |

Le serveur et la console incluent les deux modules. La présence de leurs JAR
ne déclenche aucune élection. Le membre charge le fournisseur de consensus
seulement si la configuration active CP. En son absence, le démarrage échoue
avant l’ouverture des connexions et le message indique `legio-raft`.

## Démarrer un votant de stockage

Pour une première utilisation avec des votants fixes, ajoutez ces dépendances
sur les membres de stockage A et B.

```kotlin
dependencies {
    implementation("io.fginc.legio:legio:$legioVersion")
    runtimeOnly("io.fginc.legio:legio-raft:$legioVersion")
}
```

Donnez à chaque membre un identifiant unique. Déclarez le même ensemble de
votants sur tous les membres du cluster, y compris les clients du registre.
Par exemple, pour le membre A dans le [scénario de reprise Dataset](../legio-dataset/README.fr.md#reprendre-un-job-après-la-perte-de-c), utilisez
`LegioConfig.builder().nodeId("A").cpVoters("A", "B", "D")`.
Lors de la formation initiale, A, B et D doivent se rencontrer. Ensuite, deux
votants suffisent pour valider une décision.

Sur un votant sans structures CP, `node.cp().groups()` affiche `metadata` et
`legio.engines`. Une demande de verrou signale que `legio-cp` manque.
Avec la sélection automatique par `cpMemberCount`, le registre des moteurs
reste désactivé.

Pour survivre à une coupure de tous les votants, utilisez des membres de données
avec des maps persistantes et un répertoire durable distinct par votant.
Un identifiant de membre seul ne restaure ni le vote ni le journal.
Consultez les [conditions de reprise](../legio-coordination/README.fr.md#configurer-les-votants).

## Vérification

```sh
./gradlew :legio-raft:check :legio-core:moduleSmoke :legio-dataset:moduleSmoke :legio-server:providerSmoke
./gradlew :legio-core:test --tests '*Raft*Test' --tests '*MessageFormatsTest' --tests '*EngineRegistryTest'
./gradlew :legio-core:simTest --tests '*SimulatedRegistryRestartTest' --tests '*SimulatedRaft*' --tests '*SimulatedDatasetRecoveryTest' --tests '*SimulatedStreamExactlyOnceTest'
```
