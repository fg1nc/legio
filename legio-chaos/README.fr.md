<!-- À garder synchronisé avec README.md. -->

# legio-chaos

[English](README.md)

Un banc de pannes réelles : cinq conteneurs `legio-server` sous Docker Compose, des clients qui
écrivent et lisent pendant qu'on casse le cluster, puis un vérificateur d'historique. Il sert à
vérifier, sur le vrai réseau et de vrais processus, qu'aucune écriture acquittée n'est perdue.

- **Dépend de** : rien d'autre que le JDK (`java.net.http`) ; il parle à l'API HTTP de
  [`legio-server`](../legio-server/README.fr.md) et pilote la ligne de commande `docker`. Ce n'est ni une
  bibliothèque ni un artefact publié.
- **Prérequis** : le moteur Docker et Docker Compose. `./gradlew :legio-chaos:run` construit d'abord
  l'image `legio-server` (`jibDockerBuild`), puis une image locale qui y ajoute `iptables` et
  `libfaketime` ([`Dockerfile`](Dockerfile)). Les cinq conteneurs ont `NET_ADMIN` dans leur espace
  réseau. L’image de test installe ses outils en root, puis exécute le serveur avec
  l’UID et le GID 1000. Seules les commandes `iptables` du scénario de partition sont lancées
  en root dans ces conteneurs. Les ports HTTP sont attribués sur la boucle locale (voir [`compose.yaml`](compose.yaml)).
- Le build normal ne lance que les tests du vérificateur (`HistoryTest`).

## Lancer

```bash
./gradlew :legio-chaos:run -Pscenario=partition -Pduration=45 -Pseed=42
legio-chaos partition 45 42       # après ./gradlew devInstall ; l'image legio-server doit déjà exister
```

Le lanceur installé ne construit pas l'image : lancez d'abord `./gradlew :legio-server:jibDockerBuild`.
Le projet Compose s'appelle `legio-chaos` et ne sert qu'à un essai à la fois. Après une interruption
forcée : `docker compose -p legio-chaos -f legio-chaos/compose.yaml down`.

Sortie d'un essai réussi (la commande échoue sinon) :

```
scenario=crash duration=10 seed=1
client0 Report[acknowledged=26, reads=25, errors=4, lost=0, unverified=0, invented=0, regressions=0]
…
```

## Paramètres

| Paramètre Gradle | Défaut | Effet |
|---|---|---|
| `scenario` | `crash` | `crash` : un nœud tué (`docker kill`) puis relancé ; `pause` : gelé puis repris ; `restart` : trois redémarrages ; `partition` : coupure 2 contre 3 (`iptables`) ; `clock` : horloge d'un nœud avancée de 60 s (`libfaketime`) |
| `duration` | `30` | Secondes de charge (minimum 3), hors démarrage, commandes Docker et vérification. La panne dure la moitié, au milieu |
| `seed` | `1` | Choix des nœuds victimes, sans garantie de reproduire les délais du réseau |

| Variable d'environnement | Défaut | Effet |
|---|---|---|
| `LEGIO_CHAOS_BACKUPS` | `1` | Copies de secours des nœuds (`LEGIO_BACKUP_COUNT`) |
| `LEGIO_CHAOS_CONSISTENCY` | aucune | Niveau demandé par l'en-tête `X-Legio-Consistency` à chaque requête (par exemple `QUORUM`) ; le banc vérifie que le serveur le confirme |

Par exemple, une coupure 2 contre 3 avec une majorité de trois copies sur cinq :

```bash
LEGIO_CHAOS_BACKUPS=4 LEGIO_CHAOS_CONSISTENCY=QUORUM \
  ./gradlew :legio-chaos:run -Pscenario=partition -Pduration=36 -Pseed=51
```

Pendant la coupure, la minorité ne peut pas réunir trois réponses. Les requêtes refusées ou
expirées figurent dans `errors`.

## Ce qui est vérifié

Chaque client écrit sur son nœud, lit à tour de rôle sur les cinq et garde une clé témoin par
écriture. Après le retour à cinq membres, il relit depuis le premier nœud les témoins acquittés et
son dernier registre. Le rapport compte les erreurs (transport ou HTTP), les écritures **perdues**,
**non vérifiées**, les valeurs **inventées** et les **régressions** ; une anomalie, ou une
vérification finale incomplète, fait échouer la commande. Une requête expirée a pu être appliquée, et
une lecture obsolète peut être transitoire : un essai vert ne prouve pas la cohérence de toutes les
répliques. Sans variables, la politique par défaut autorise des lectures plus anciennes de l'autre côté
d'une coupure ; le vérificateur signale ces régressions dans les deux modes.

## Voir aussi

[Référence](../docs/REFERENCE.fr.md#banc-de-pannes-réelles) · [ARCHITECTURE.md](../docs/ARCHITECTURE.fr.md) (§10, tests) ·
le test déterministe équivalent, sans Docker : `./gradlew :legio-core:simTest`, et la démo
`split-heal` de [`legio-examples`](../legio-examples/README.fr.md) (coupure 2 | 3 en mémoire).

## Endurance

Ce parcours garde le même cluster pendant toute la durée demandée. Lancez les scénarios de panne
séparément. Vérifiez d’abord qu’aucun autre essai n’utilise le projet Compose `legio-chaos`.

```bash
./gradlew :legio-server:jibDockerBuild :legio-chaos:classes
cd legio-chaos
LEGIO_CHAOS_BACKUPS=4 LEGIO_CHAOS_CONSISTENCY=QUORUM \
  java -cp build/classes/java/main io.fginc.legio.chaos.Endurance 86400 /tmp/legio-endurance-24h
```

Le premier argument fixe la durée de charge en secondes, hors préparation et relecture finale.
Le répertoire de résultats doit être nouveau. Chaque client écrit sur une clé unique, lit sur un
autre membre en cas de succès, puis attend deux secondes. Les cinq clients conservent leurs
acquittements dans les fichiers `.acked`. Après convergence, chacun relit tous ses témoins
depuis le premier membre. Les journaux TSV enregistrent l’instant UTC, le numéro du membre
(à partir de zéro), la commande, la clé, le succès et la valeur. Les relevés Docker JSONL couvrent
le démarrage, la charge environ chaque minute, la convergence et la fin des vérifications.

Le fichier `SUCCESS` apparaît seulement après une vérification complète et l’arrêt du banc.
Une lecture impossible, absente ou différente fait échouer la vérification. Les écritures sans
confirmation sont comptées séparément, car leur effet est inconnu. Contrôlez aussi leur fréquence
pour évaluer la disponibilité. Les témoins s’accumulent volontairement dans le cluster, avec
environ 216 000 clés en 24 heures à ce rythme. Un exercice court utilise les mêmes vérifications,
par exemple avec `10` à la place de `86400` et un autre dossier.

Les scénarios de coupure et de redémarrage décrits plus haut se lancent séparément.
