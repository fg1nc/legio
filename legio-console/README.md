# legio-console

`legio-console` démarre un nœud (membre lite par défaut) et exécute les commandes de
[`legio`](../legio-cli/README.md) directement sur ce membre. Deux consoles sur le même réseau se
trouvent par multicast. Pour interroger un serveur sans rejoindre le cluster, utilisez `legio`.

Le lanceur `io.fginc.legio.console.LegioConsole` utilise le cœur par son API publique, les commandes et
l'éditeur de `legio-cli`, les rendus de `legio-reports`, Picocli pour les commandes propres au nœud
et slf4j avec Logback pour les logs. Avec `--ui`, il sert aussi une
[page web locale](#interface-web) par le serveur HTTP du JDK.

Avec `legio-console --trust-admin`, la console sert exclusivement l’autorité
[Trusted Nodes](../docs/guides/trusted-nodes.md) et sa page d’administration locale.
Pour démarrer un membre approuvé, lancez `legio-console --trust-dir=/chemin/du/profil`.
Avec `--ui`, **Membres → Trusted Nodes** permet de [consulter les décisions et échéances](../docs/guides/trusted-nodes.md#consulter-les-échéances-dans-observatory)
si l’autorité a désigné ce profil avec `LEGIO_TRUST_OBSERVER`.

Les modules courants sont inclus, sauf le streaming et le stockage hors tas.
Voir [ce que contient la console](../docs/guides/modules.md#serveur-et-console).

## Lancer

```bash
./gradlew :legio-console:installDist
legio-console/build/install/legio-console/bin/legio-console   # ou legio-console après ./gradlew devInstall
./gradlew console                                             # essai rapide, sans installation
legio-console shell                                           # comme legio-console sans argument
legio-console --data                                          # peut héberger les données, même seul
legio-console --data tui                                      # plein écran en mode données
legio-console < commandes.txt                                 # script
legio-console info --json                                     # une commande, puis départ du nœud
legio-console --ui                                            # shell et page web locale
legio-console tui                                             # plein écran, voir plus bas
legio-console --help                                          # les options, sans démarrer de nœud
legio-console --seeds=10.8.0.11 --lite-member members         # options du membre, puis commande
```

Le shell, le plein écran, la page web et les commandes ponctuelles rejoignent le cluster en
**lite** par défaut. Ils peuvent lire et écrire via les membres de données et soumettre des tâches
sans les exécuter. Avec `--data`, la console participe aussi au calcul. Pour essayer les
commandes ci-dessous sans serveur, démarrez `legio-console --data`. Avec Gradle, utilisez
`./gradlew :legio-console:run --args=--data`.

`--data` équivaut à `--lite-member=false`. Choisissez une seule de ces options et placez-la
avant la commande. L’option explicite prime sur `LEGIO_LITE_MEMBER`. Dans Observatory, le
type reste `Console` quel que soit le rôle. La console lite a zéro primaire et zéro copie.

En mode ponctuel, le nœud quitte le cluster après la commande. Gardez un autre membre de données
actif pour conserver les valeurs en mémoire entre deux invocations. Dans un terminal, les flèches
et Ctrl-R parcourent l'historique partagé dans `~/.legio_history`. Tab complète les commandes,
les noms de maps et les chemins locaux. Ctrl-C efface la ligne. Avec `./gradlew console` ou une
entrée redirigée, la console lit des lignes brutes, sans bannière ni invite. Seuls les résultats
vont sur la sortie standard. Les erreurs et avertissements vont sur la sortie d'erreur.

```
legio> use cities
legio:cities> put FR Paris
legio:cities> put countries FR France
legio:cities> get FR
Paris
legio:cities> get countries FR
France
legio:cities> where FR
```

## Commandes

`help` liste les commandes et `help <commande>` précise les arguments. `use <map>` sélectionne la
map de la session. Le nom explicite la remplace pour une seule commande. Entourez de guillemets
doubles les valeurs contenant des espaces, par exemple `put US "New York"`. En mode ponctuel,
`put <map> <clé> -` lit la valeur sur l'entrée standard.

| Groupe | Commandes |
|---|---|
| Maps | `use <map>`, `maps`, `stats`, `keys`, `list`, `size`, `contains`, `put`, `get`, `del`, `putIfAbsent`, `replace`, `clear` |
| Fichiers (`use files <arbre>`) | `upload <local> <chemin>`, `download <chemin> <local>`, `ls`, `cat`, `rm`, `mv`, `mkdir` |
| Calcul | `fill [--seed=<n>] <nombre>`, `total`, `top <n>` sur `orders`, `where [<map>] <clé>`, `nodes [<map>]` |
| Structures | `counter get`, `counter add`, `set add`, `set remove`, `set list`, `queue offer`, `queue peek`, `queue poll`, `queue size`, `topic publish`, `id` |
| Événements | `watch <map> [clé]`, `subscribe <topic> [--capacity N]`, chacun avec `--json` |
| Applications | `apps [--json]`, `undeploy <id>` |
| Cluster | `members`, `info [--json]`, `doctor [--json]`, `state [ACTIVE\|FROZEN\|PASSIVE]` |
| Maps persistantes | `persistence` (étape du redémarrage et journal de ce nœud), `backup [<nom>]`, `restore <nom>` (sous `LEGIO_BACKUP_DIR`) |
| Console | `network [<uuid>]`, `log tail`, `logs [on\|off]`, `tui` (plein écran), `quit` (alias `exit`) ou Ctrl-D pour transmettre les données et quitter le cluster |

Dans le shell ou en plein écran, essayez `watch cities FR`, puis écrivez depuis un autre membre.
Le terminal web attend la fin de chaque commande et refuse les écoutes continues. Ctrl-C arrête
l’écoute et garde le membre dans le cluster. `legio-console subscribe actu --json` lit le topic
en mode ponctuel. Les [formats et avertissements de perte](../legio-cli/README.md#événements-en-direct)
sont communs aux deux lanceurs. Le membre embarqué lit directement auprès du cluster.

Les [commandes de maps](../legio-cli/README.md#maps) acceptent les mêmes options en embarqué,
dont `--json`, `--replicated`, `--consistency` et `put --ttl` en secondes. `list` et `keys` affichent
50 résultats par défaut. Exemple après `use cities` dans le shell, `list --limit 10 --offset 10`.
Le membre est de confiance et `clear` vide toute la map sélectionnée.

Par défaut, `put`, `del`, `clear` et `undeploy` sont silencieux. En ponctuel, un `get`, `del` ou `undeploy` sans résultat
renvoie le code 1. Avec une entrée redirigée, la dernière ligne non vide détermine le code de sortie
(0 pour `quit` ou `exit`). `info` interroge tous les membres, y compris avec l'alias `info --cluster`.
`nodes` affiche les entrées locales de `orders` et, si elle est indiquée ou sélectionnée, de la
seconde map. `fill` remplace le contenu de `orders`.

Pour essayer une file dans le shell, tapez `queue offer jobs x`, puis `queue poll jobs --wait 2`.
Chaque [commande de structure](../legio-cli/README.md#structures-distribuées) accepte `--json`.
Utilisez la même capacité sur tous les membres et à chaque appel, y compris pour `peek` et `size`.

Les commandes de calcul envoient des tâches aux membres de données, qui n'ont pas besoin des
classes de la console. Avant chaque commande, la console range ses classes de calcul dans le
cluster ([`applications()`](../docs/reference/compute.md#code-et-langages), identifiant
`legio-console-<empreinte>`, une fois par version) et y enveloppe ses tâches. Un `legio-server`, ou
toute autre application, peut donc être membre de données. La console qui range une nouvelle version
retire les anciennes avec `retain("legio-console-", 1)`. Deux
consoles de versions différentes sur le même cluster se retirent donc l'une l'autre à chaque
commande, et une commande de l'autre qui tourne à cet instant peut échouer (« Application not
deployed »). Relancez alors la commande. `apps` liste les applications déployées (classes, octets, date),
`undeploy <id>` en retire une. Un membre qui ne peut pas charger une
classe (versions de Legio mélangées) donne une erreur d'une ligne,
`total failed: a member cannot load class …`. Exemple complet dans [Essayer](../REFERENCE.md#essayer).

## Interface web

```bash
legio-console --ui                                 # membre lite, page ouverte dans le navigateur
legio-console --ui --data                          # membre de données
legio-console --ui --ui-port 8090 --no-browser     # port fixe, l'URL est seulement affichée
legio-console --ui --ui-bind 0.0.0.0               # joignable depuis le réseau, avec avertissement
./gradlew :legio-console:run --args=--ui           # essai rapide, sans installation
```

Avec `--ui`, la console démarre le nœud comme d'habitude, sert une page sur `127.0.0.1` (port choisi
par le système sans `--ui-port`), affiche son adresse (`Web console: http://127.0.0.1:…/?token=…`)
et l'ouvre dans le navigateur par défaut. Le shell reste disponible dans le terminal. La page et le
shell ont chacun leur session (`use` de l'un ne change pas l'autre).

Par défaut, le nœud rejoint le cluster en membre lite. Il ne porte aucune partition, si bien qu'ouvrir ou fermer
la console ne déclenche aucune migration. Les maps, structures et fichiers sont stockés par les
membres de données, et les tâches de calcul tournent sur eux. Pour les héberger localement,
lancez `legio-console --ui --data`.

**Depuis un autre membre.** Dans **Membres**, cliquez sur **Ouvrir** à la ligne de type
`Console` pour retrouver la même vue. Le lien réutilise la session ouverte au lancement
dans ce navigateur. Si la page répond 401, ouvrez d’abord le lien à usage unique affiché
par la console. L’attribut `legio.console.url` contient uniquement l’adresse de la page
et disparaît à sa fermeture. Avec l’écoute locale par défaut, le lien est proposé si le
membre et le navigateur utilisent des adresses de boucle locale. « Web indisponible »
indique qu’aucun lien utilisable n’est annoncé, notamment lors d’un lancement sans `--ui`.

![legio-console --ui : membres](../docs/images/legio-console-ui.png)
![legio-console --ui : map](../docs/images/legio-console-ui-maps.png)

| Page | Onglet | Contenu |
|---|---|---|
| **Accueil** | | [Legio Observatory](../docs/reference/observability.md#console-web) : état du cluster, courbe, derniers événements, répartition des données, diagnostic |
| **Membres** | Liste | États, stockage, copies ; le volet d’un membre donne ses ressources JVM, ses copies et sa [maintenance](../docs/guides/maintenance.md#depuis-la-console-web) |
| | Liaisons | Tests directs depuis le membre embarqué et échanges entre deux membres |
| | Flux | [Suivi d’une clé, réplication et trafic TCP animé](../docs/guides/observatory-flux.md) |
| | Consensus | [Groupes Raft, élections et verrous détenus](../docs/guides/observatory-cp.md) |
| | Redémarrage | [Redémarrage progressif](../docs/guides/rolling-restart.md) de tous les serveurs |
| | Accès | [Registre Trusted Nodes](../docs/guides/trusted-nodes.md) |
| **Partitions** | Grille | Les 271 partitions colorées par primaire, détail d'une partition |
| | Équilibre | [Primaires, volume et activité](../docs/guides/observatory-partitions.md) de chaque membre |
| | Transferts | Copies en cours |
| **Données** | Maps | [Comparer les maps](../docs/guides/map-explorer.md), entrées paginées et filtrées ; **Écrire une entrée** ouvre `put` (TTL), `get`, `contains`, `del`, `putIfAbsent`, `replace`, avec la cohérence par opération ; `clear`, maps répliquées |
| | Fichiers | `legio:/demo/…` : parcours, dépôt depuis le navigateur, téléchargement, `cat`, `mv`, `rm`, `mkdir` |
| | Structures | Compteurs, ensembles, files (capacité, attente de `poll`), topics, identifiants |
| **Calculs** | Jobs | [Historique et résultats](../docs/guides/compute-history.md), graphe des étapes, plan expliqué, durées, octets redistribués, partitions lentes et relances |
| | Détachés | [Calculs détachés](../docs/guides/compute.md#détacher-un-calcul-de-son-client), planifiés et services : état, étapes, annulation, suppression |
| | Tâches | [Tâches distribuées, CPU et allocations](../docs/guides/compute-history.md#suivre-les-tâches-et-mesurer-leurs-ressources) |
| | Lots | [Lots durables](../legio-batch/README.md#suivre-un-lot-et-mesurer-le-risque) : résultats enregistrés, coût d’un arrêt, protection |
| | SQL Studio | [Requêtes sur des fichiers Parquet](#sql-studio) |
| | Lancer | `fill`, `total`, `top`, `where`, `nodes`, avec les tâches de la console |
| | Applications | Applications déployées (retrait possible) |
| **Journal** | | [Historique du service](../docs/guides/incidents.md) et changements observés par la page |

Le bouton **Terminal**, en bas du menu, ouvre sur n’importe quelle page les commandes du shell avec la
même sortie, guillemets compris, et l’historique avec ↑ et ↓.

Les formulaires de commande utilisent le même shell et produisent la même sortie. Ils envoient
les mots de la commande, ce qui permet des espaces et des guillemets
dans une valeur. Ils traitent chaque saisie comme une donnée : le nom de la commande et les options
que la page ajoute (`--ttl=120`, `--capacity=4`…) viennent d'abord, puis `--`, puis ce qui a été
tapé. Une clé `--help`, une valeur `-42` ou un fichier `-f` sont donc écrits tels quels, et le
résultat affiche la commande exécutée, par exemple `put --ttl=120 -- villes --help -42`. Dans le
terminal, comme dans le shell, un mot qui commence par `-` reste une option : `put m k -42` répond
`unknown option -42`, et `put m k -- -42` écrit `-42`. La valeur `-` seule de `put` désigne l'entrée
standard, même après `--`, et n'est pas acceptée par la page.

Les transferts de fichiers et le diagnostic réseau ont chacun leur route. Dans
**Membres → Liaisons**, **Tester les liaisons** lance les pings depuis le membre embarqué, même s’il est lite.
**Observer la liaison** montre les [flux TCP entre deux membres](../docs/guides/observatory-network.md)
au choix, même lorsque la console ne fait pas partie de cette paire.
La page relève le CPU et le tas de la JVM locale toutes les deux secondes sur `GET /api/observatory`
avec la session de la console. Le volet du membre interroge aussi les [ressources de sa JVM](../docs/guides/observatory-jvm.md)
par le transport du cluster. Le graphique de latence HTTP est réservé à `legio-server`.
La vue du cluster arrive par Server-Sent Events. Le nœud lit `info --json` et `apps --json` chaque
seconde tant qu'une page écoute, et n'envoie que ce qui a changé. Chaque page reçoit par sa propre
connexion le dernier état : une page qui lit lentement saute les états manqués sans retenir les
autres. Au plus 32 pages suivent la vue à la fois. Les documents JSON sont ceux des
commandes. Le style, l'icône, la vue du cluster et la grille des partitions sont partagés avec la
console web de `legio-server` (`legio-reports`, `io/fginc/legio/reports/ui/`), qui reste en lecture seule.

**Sécurité.** Deux jetons aléatoires de 256 bits sont tirés à chaque lancement. Le jeton de lien
figure seulement dans l'URL affichée, et il ne sert qu'une fois : la première visite l'échange
contre un cookie de session (`HttpOnly`, `SameSite=Strict`). Une page intermédiaire ouvre aussitôt
la même adresse sans jeton. Cette navigation depuis la console permet à Safari d’envoyer le cookie
même quand le lancement part d’un fichier local. Une deuxième visite avec le même lien reçoit 401,
sauf dans le navigateur qui tient déjà la session. Le navigateur est ouvert
sur un petit fichier privé (répertoire en 0700, fichier en 0600, supprimé dès que le lien a servi)
qui mène à l'URL : le jeton ne figure jamais dans les arguments d'un processus, que tout utilisateur
de la machine peut lire (`ps`, `/proc/<pid>/cmdline`). Avec `--no-browser`, ouvrez l'URL affichée
vous-même ; pour une nouvelle session, relancez la console. Le cookie ouvre les lectures (page,
fichiers, flux d'événements, téléchargements) ; toute autre requête doit porter le jeton de session
dans l'en-tête `X-Legio-Token`, qu'une page d'un autre site ne peut pas ajouter : le cookie seul
n'écrit jamais, même s'il part avec les requêtes d'un autre site local. Sinon, la réponse est 401.
Les autres pages du navigateur et les autres utilisateurs de la machine n'ont donc pas accès à la
console. La page s'interdit l'affichage en cadre et n'envoie pas de `Referer`. Elle écoute sur
`127.0.0.1` par défaut. Avec `--ui-bind`, la console avertit que quiconque obtient l'URL peut lancer
des commandes sur le nœud. Le trafic n'est pas chiffré : réservez cet usage à un réseau de confiance.

**Quitter.** Le bouton « Quitter » de la page, ou `quit` tapé dans son terminal, fait quitter le
cluster au nœud et arrête la console, shell compris. `quit` ou Ctrl-D dans le shell arrête aussi la
page. Fermer le terminal ou tuer le processus (`SIGTERM`) fait également quitter le cluster
proprement. Avec une entrée redirigée (`legio-console --ui < /dev/null`, lancement en arrière-plan),
la page reste servie après la fin de l'entrée, jusqu'à « Quitter ».

| Route (session exigée) | Effet |
|---|---|
| `GET /?token=…` | Ouvre la session (cookie) et renvoie une page HTML qui ouvre `/` |
| `GET /`, `GET /ui/<fichier>` | La page et ses fichiers |
| `GET /api/events` | Flux SSE : `event: info` (document de `info --json`), `event: apps` (`apps --json`) |
| `GET /api/trusted-nodes` | Décisions et échéances en lecture seule quand l’autorité a désigné ce profil |
| `POST /api/network?peers=west,east` | [Diagnostic direct](../legio-server/README.md#diagnostic-réseau) sur un à huit pairs affichés |
| `POST /api/run` | Formulaire `w=put&w=villes&w=FR&w=Paris` (mots d'une commande, analysés comme ceux du shell : options avant ou après, `--` les termine) ou `line=…` (terminal de la page) : `{"code":0,"output":"…","errors":"","finished":false,"prompt":"legio> "}` |
| `GET /api/files?path=<rép>` | Répertoire de `legio:/demo/`, au format de `/api/files/demo` de `legio-server` |
| `GET` ou `PUT /api/files/content?path=<fichier>` | Téléchargement, ou écriture du corps de la requête (répertoires parents créés) |
| `GET /api/jobs`, `POST /api/jobs/cancel`, `POST /api/jobs/remove` | Calculs de `legio.jobs()` que ce membre peut lire. Formulaire `id=<id>` pour annuler ou supprimer : 403 sans le droit, 503 si le cluster refuse, comme pendant une coupure réseau |
| `GET /api/sql/tables`, `GET /api/sql/table?path=<arbre>/<rép>` | Tables de [SQL Studio](#sql-studio), et colonnes de l’une d’elles |
| `POST /api/sql/explain`, `POST /api/sql/run` | Formulaire `sql=SELECT …` : plan de la requête, ou son lancement. 409 si une autre est en cours |
| `GET /api/sql/run`, `POST /api/sql/cancel` | État et lignes de la dernière requête. Annulation avec `id=<id>` |
| `POST /api/quit` | Quitte le cluster et arrête la console |

`WebConsoleTest` vérifie l'API contre un cluster réel (console lite et deux membres de données), le
refus sans jeton, le flux d'événements, et la page dans un navigateur sans fenêtre, chaque formulaire
compris avec des saisies `--help`, `-x` et `-42`. Le test pilote
par le protocole DevTools le Chrome, Chromium ou Edge installé, ou celui de `LEGIO_TEST_BROWSER`. Il est
ignoré sans navigateur. `LEGIO_TEST_SCREENSHOTS=<dossier>` y enregistre les captures de chaque page.

## Plein écran

`legio-console tui`, ou `tui` dans le shell, occupe tout le terminal (écran alternatif de JLine,
sans dépendance de plus). Les panneaux se rafraîchissent chaque seconde par l'API publique du nœud :

- **Members** : chaque membre, son état SWIM (`ALIVE`, `SUSPECT`, `DEAD`, `LEFT`), son rôle, ses
  partitions primaires et copies, ses entrées et son incarnation. `*` marque ce nœud.
- **Partitions** : redondance, partitions à risque, migrations en cours, puis le primaire et les
  copies de chaque partition, avec l'état d'une copie qui n'est pas encore active.
- **Maps** : entrées, octets, lectures réussies et manquées, écritures. Entrée sur une map affiche
  ses entrées par pages, comme `list`.
- **Structures** : le nombre de files et de topics du cluster, puis la valeur des compteurs, ensembles,
  files et topics nommés par une commande depuis cet écran. L'API ne liste pas les structures d'un
  cluster.
- **Applications** : les applications déployées, dont les tâches de calcul de la console.
- **Output** : le résultat des commandes.
- **Logs** : le journal du nœud, tous les messages depuis INFO comme dans `legio-console.log`.
  Ils ne s'affichent plus au-dessus de l'invite pendant ce temps.

La ligne du bas exécute les commandes du shell, avec le même historique `~/.legio_history`,
Ctrl-R, Tab et `use <map>`. Elle a le curseur au départ. Échap ou Tab sur une ligne vide passent
aux panneaux, `:` ou Échap y reviennent.

| Touches | Ligne de commande | Panneaux |
|---|---|---|
| Tab, Maj-Tab | complète la ligne ; vide, passe aux panneaux | panneau suivant, précédent |
| Gauche, Droite | déplacent le curseur | panneau voisin ; page voisine des entrées d'une map |
| Haut, Bas | historique | défilement ; sélection d'une map |
| PgPréc, PgSuiv | défilent la sortie | défilent le panneau ; page des entrées d'une map |
| Début, Fin | début, fin de ligne | premier, dernier message (la fin suit les nouveaux) |
| Entrée | exécute la commande | entrées de la map choisie |
| Échap | panneaux (annule une recherche Ctrl-R) | retour à la liste des maps, puis à la ligne de commande |
| Ctrl-R, Ctrl-G | recherche dans l'historique, annulation | |
| Ctrl-A, Ctrl-E, Ctrl-K, Ctrl-U, Ctrl-W, Ctrl-C | édition, Ctrl-C vide la ligne | |
| Ctrl-L | redessine l'écran | redessine l'écran |
| `q`, Ctrl-D | Ctrl-D sur une ligne vide quitte | quittent |

`q`, Ctrl-D ou `quit` ferment l'écran. Lancé par `legio-console tui`, le nœud transmet alors ses
données et quitte le cluster. Depuis le shell, on retrouve l'invite et `quit` quitte le cluster.
L'écran suit le redimensionnement du terminal et demande au moins 60 colonnes sur 16 lignes. Les
couleurs suivent `LEGIO_LOG_COLOR` et `NO_COLOR`. Sans couleurs, le panneau actif garde son double
cadre et la map choisie sa vidéo inverse. Avec une entrée ou une sortie redirigée, par exemple
`./gradlew console` ou un script, `tui` refuse avec un message et le code 2.

Une commande s'exécute comme dans le shell : une commande longue retient le clavier, pas les
panneaux. Exemple avec un `legio-server` comme second membre, après `fill 200`, `total` et
`queue offer jobs build --capacity 10` :

```
 legio  cluster 'demo'  node 127.0.0.1:27317  2 members  redundancy SAFE  ACTIVE                               17:05:21
┌─ Members (2, 2 data, * this node) ─────────────────────────────┐┌─ Partitions ───────────────────────────────────────┐
│MEMBER           STATE   ROLE PRIM BACK ENTRIES INC             ││271 partitions, 1 backup each, redundancy SAFE      │
│127.0.0.1:22750  ALIVE   data  131  140      83   1             ││0 at risk, 0 migrations                             │
│127.0.0.1:27317* ALIVE   data  140  131     119   0             ││PART  PRIMARY               BACKUPS                 │
│                                                                ││p0    127.0.0.1:22750       127.0.0.1:27317         │
│                                                                ││p1    127.0.0.1:27317       127.0.0.1:22750         │
│                                                                ││p2    127.0.0.1:22750       127.0.0.1:27317         │
│                                                                ││p3    127.0.0.1:22750       127.0.0.1:27317         │
└────────────────────────────────────────────────────────────────┘└─────────────────────────────────────────── 1-7/274 ┘
┌─ Maps (Enter: entries) ──────────────────────┐┌─ Structures ─────────────────────┐┌─ Applications ───────────────────┐
│MAP    ENTRIES    BYTES   HITS MISSES   PUTS  ││cluster: 1 queue, 0 topics        ││legio-console-85106f221fe6c3e3    │
│orders     200  23.2 KB    200      0    200  ││queue jobs: 1/10                  ││  8 classes, 24.4 KB, 2026-12-21 1│
│                                              ││                                  ││                                  │
│                                              ││                                  ││                                  │
│                                              ││                                  ││                                  │
│                                              ││                                  ││                                  │
│                                              ││                                  ││                                  │
└──────────────────────────────────────────────┘└──────────────────────────────────┘└──────────────────────────────────┘
┌─ Output ───────────────────────────────────────────────────────┐┌─ Logs ─────────────────────────────────────────────┐
│legio> fill 200                                                 ││                                                    │
│200 orders written to map orders in 58 ms (seed 2026), e.g. Orde││                                                    │
│legio> total                                                    ││                                                    │
│total: 200 orders, 31,600.56 EUR, average 158.00 EUR, in 93 ms: ││                                                    │
│  127.0.0.1:22750 (3c342079): 82 orders, 12,460.32 EUR (41.0 % o││                                                    │
│  127.0.0.1:27317 (084f561c): 118 orders, 19,140.24 EUR (59.0 % ││                                                    │
│legio> queue offer jobs build --capacity 10                     ││                                                    │
│true                                                            ││                                                    │
│                                                                ││                                                    │
│                                                                ││                                                    │
│                                                                ││                                                    │
│                                                                ││                                                    │
│                                                                ││                                                    │
└────────────────────────────────────────────────────────────────┘└────────────────────────────────────────────────────┘
Enter run  Tab complete  Up/Down history  Ctrl-R search  PgUp/PgDn output  Esc panels  Ctrl-D quit
legio>
```

## SQL Studio

**Calculs → SQL Studio** interroge en SQL des fichiers Parquet, sans déclarer leurs colonnes : elles sont lues dans les
fichiers. Il interroge aussi les maps de `Row` dont l’application a déclaré les colonnes.

```bash
legio-console --ui          # rejoint les legio-server
legio-console --ui --data   # seule, sur un poste
```

1. **Charger un fichier Parquet** envoie `ventes.parquet` de votre poste vers `legio:/demo/tables/ventes/`. Il devient la
   table `ventes`, et la page prépare une requête.
2. Complétez la requête, puis **Exécuter** ou Ctrl + Entrée. **Expliquer** montre, sans rien calculer, les étapes
   dans les termes de la requête : lectures, filtres, jointures, regroupements. Le plan technique est repliable en dessous.
3. **Jointures** choisit comment réunir deux tables : voir [Comparer les jointures](#comparer-les-jointures).
4. **Voir l’exécution** ouvre le job, avec ses étapes et la part de chaque membre.

L’éditeur est [Monaco](https://microsoft.github.io/monaco-editor/), celui de VS Code, inclus dans la console : il fonctionne sans
Internet. Il colore le SQL et souligne l’erreur d’une requête refusée. Ctrl + Espace propose les tables, les colonnes des
tables de la requête et les mots acceptés par `legio-sql`. Les colonnes d’une URL ne sont pas proposées. F1 liste les
autres commandes : rechercher, remplacer, plusieurs curseurs…

```sql
SELECT ville, COUNT(*) AS nb, SUM(montant) AS total
FROM ventes
GROUP BY ville
```

`FROM` et `JOIN` acceptent :

| Écriture | Données lues |
|---|---|
| `ventes` | Dossier `ventes` ou `ventes.parquet` d’une arborescence `legio:/`. S’il y en a plusieurs, la requête est refusée |
| `"legio:/data/ventes"` | Tous les fichiers `.parquet` de ce dossier, sans ses sous-dossiers |
| `"legio:/data/ventes/2026.parquet"` | Ce fichier |
| `clients` ou `"map:clients"` | Valeurs `Row` de la map `clients`, si ses colonnes sont déclarées |
| `clients` ou `"jdbc:clients"` | Table `clients` d’une base, si la console la [déclare](#tables-dune-base-de-données) |
| `"https://exemple.org/ventes.parquet"` | Ce fichier, 512 Mio au plus |

Dans l’onglet **Fichiers**, **Interroger en SQL** prépare une requête sur le fichier choisi.

- **Maps.** Une map ne décrit pas ses colonnes : l’application les déclare une fois pour le cluster, avec
  [`SqlMaps`](../legio-sql/README.md#sources). La map rejoint alors la liste des tables. Sa clé n’est pas une colonne. Si un fichier
  Parquet porte le même nom, écrivez `"map:clients"`.
- **URL.** La console télécharge le fichier dans `legio:/sql-studio/` pour que les membres puissent le lire. Elle le garde
  tant que le serveur le dit inchangé et l’efface en s’arrêtant. Une console tuée laisse ses copies. La console ouvre l’URL
  depuis son réseau : une session peut donc lire un fichier Parquet que seule cette machine atteint.
- **Limites.** Une requête à la fois, 30 secondes de calcul, 200 lignes et 1 Mio affichés. L’aperçu ne réduit pas le
  coût d’une agrégation.
- **Lecture répartie.** Une tâche lit un groupe de lignes. Un fichier à un seul groupe est lu par un seul membre.
- **Colonnes.** Une colonne d’un [type non pris en charge](../legio-sql/README.md#sources), comme un horodatage ou une liste, est
  signalée et absente des requêtes, `SELECT *` compris. Le résultat nomme les colonnes ainsi ignorées. Le résultat affiche le type de chaque colonne, même sans aucune ligne.
- **SQL.** Lecture seule, avec la [syntaxe de `legio-sql`](../legio-sql/README.md#sql-accepté).
- **Droits.** La session voit toutes les arborescences, comme le terminal de la page.
- **Plusieurs consoles.** Chacune a sa session et sa requête : une autre console ne peut ni lire son résultat ni l’annuler. Elle
  voit le job dans la liste, sans le texte de la requête.
- **Session expirée.** Une console redémarrée ne reconnaît plus la page ouverte. La page le dit et garde votre requête : copiez-la,
  puis ouvrez la nouvelle adresse affichée par `legio-console`. Rien n’est relancé.
- **Membres.** Tout membre où Dataset est activé peut exécuter une part des requêtes, consoles comprises, même sans
  héberger de données : il lui faut `legio-sql`, sinon elles échouent. `legio-server` et la console l’incluent. Ajoutez-le aux
  applications qui activent Dataset, et mettez à jour les serveurs plus anciens.

### Comparer les jointures

Une petite table peut être copiée sur chaque membre, ou les deux tables redistribuées par clé. Le résultat est le même. La
liste **Jointures** offre trois choix, valables pour toutes les jointures de la requête :

| Choix | Effet |
|---|---|
| Choix automatique (par défaut) | Copie une table estimée à 16 Mio au plus, comme [`legio-sql`](../legio-sql/README.md#jointures) |
| Copier la petite table | Copie jusqu’à 64 Mio. Chaque membre garde la copie sur son tas pendant la requête |
| Redistribuer les deux tables | Ne copie jamais |

Une map, une table JDBC ou le résultat d’une autre jointure ne sont jamais copiés : la page dit alors que la copie est impossible.

Après l’exécution, la page affiche pour chaque jointure la stratégie prévue et celle utilisée. Elles diffèrent quand une table
lue dépasse la limite : la copie est abandonnée et la requête recommence en redistribuant toutes les tables.

Exécutez la même requête avec un autre choix : le tableau garde la dernière exécution de chacun, jusqu’à ce que le texte change.

- **Durée du calcul.** Du lancement du job à sa dernière ligne, sans la préparation, avec l’essai abandonné s’il y en a un. Une
  première exécution est souvent plus lente : relancez avant de conclure.
- **Écrit pour l’échange.** Octets préparés pour être copiés ou redistribués. Une copie n’y compte qu’une fois.
- **Reçu d’autres membres.** Octets qui ont changé de membre : une copie compte pour chaque membre qui l’a reçue. `0 o` est une
  mesure, normale sur un seul membre. `non mesuré` signifie que la mesure manque.

### Tables d’une base de données

Un fichier de propriétés donne la connexion. La console trouve elle-même les tables et les vues, avec leurs colonnes :

```properties
database.boutique.url=jdbc:postgresql://db/boutique
database.boutique.user=lecteur
database.boutique.password-variable=BOUTIQUE_PASSWORD
```

```bash
legio-console --ui --sql-databases=databases.properties      # ou LEGIO_SQL_DATABASES
```

- **Tables.** « Actualiser les tables » relit la liste, limitée à 1 000 tables par base. Une requête nomme une table `clients`, ou
  `"jdbc:boutique.public.clients"` si une autre porte le même nom. Une base qui ne répond pas en 5 secondes est signalée, sans bloquer
  les autres tables.
- **Mot de passe.** Le fichier donne le nom d’une variable d’environnement, jamais le mot de passe. Chaque serveur et la console
  lisent cette variable chez eux. Une URL qui contient un mot de passe est refusée au démarrage. La page ne reçoit que les noms des
  tables et des bases ; une erreur de la base peut toutefois citer son adresse ou l’utilisateur.
- **Droits.** Toute session de la console lit ce que l’utilisateur de la base peut lire. Donnez-lui un accès en lecture, limité aux
  tables à proposer. PostgreSQL liste aussi les tables interdites, sauf avec `?hideUnprivilegedObjects=true` dans l’URL.
- **Pilote JDBC.** Il n’est pas fourni. Copiez son fichier `.jar` dans un dossier `drivers` de la console et de chaque `legio-server`,
  puis redémarrez-les. Une installation par Gradle l’attend à côté de `lib`. Avec l’image Docker de `legio-server`, montez dans `/app/drivers` un dossier qui le contient. Avec les
  archives des versions publiées, créez le dossier `drivers` : `legio-server/lib/app/drivers` sous Linux,
  `legio-server.app/Contents/app/drivers` sous macOS, `legio-server\app\drivers` sous Windows, et de même pour `legio-console`.
  Toute application où Dataset est activé et qui contient `legio-sql` en a aussi besoin.
- **Réseau.** La console et tous ces membres se connectent à la base. Ajoutez à l’URL le délai de connexion de votre pilote, comme
  `?connectTimeout=5` pour PostgreSQL : sinon une base injoignable peut faire attendre longtemps.
- **Lecture.** Une seule tâche lit une table. La base n’envoie que les colonnes utiles et applique une partie du `WHERE`. Annuler la
  requête, ou dépasser 30 secondes, arrête aussi celle de la base.
- **Colonnes.** Les types viennent de la base. Ceux que SQL Studio ne lit pas, comme un horodatage, un `UUID` ou un `NUMERIC` sans
  précision, sont signalés et absents des requêtes.

### Modifier cet écran

SQL Studio est un module React en TypeScript, dans [`src/main/web`](src/main/web). Le reste de la page est en JavaScript simple.
Gradle télécharge Node.js, installe les paquets de `package-lock.json`, puis compile : `./gradlew :legio-console:installDist`
suffit. Node.js ne sert qu’au build ; à l’exécution, la console envoie des fichiers au navigateur.

## Configuration

La console lit les [variables du cœur](../docs/reference/configuration.md#configuration), notamment
`LEGIO_CLUSTER_NAME`, `LEGIO_SEEDS` si le multicast est bloqué, `LEGIO_LITE_MEMBER=false` pour un
membre de données, `LEGIO_BANNER`…

| Variable | Défaut | Effet |
|---|---|---|
| `LEGIO_CONSOLE_LOG` | `legio-console.log` du dossier courant | Fichier des logs du nœud (ajouté à la fin, tous les niveaux depuis INFO) |
| `LEGIO_LOG_COLOR` | `auto` | Couleurs de l'écran : `auto` (terminal, sans `NO_COLOR`), `always`, `never` |
| `LEGIO_UI_THEME` | `neutre` | Couleurs, polices et icône de la page de `--ui`. Un nom inconnu arrête la console |

Le lanceur passe `--enable-native-access=ALL-UNNAMED` à la JVM, pour le fournisseur de terminal FFM de
JLine (sinon Java affiche un avertissement).

## Voir aussi

[Référence](../REFERENCE.md#essayer) · [ARCHITECTURE.md](../ARCHITECTURE.md) · les démos de
[`legio-examples`](../legio-examples/README.md) montrent les mêmes fonctions en code (`map`, `files`,
`compute`, `lite`) ; la console n'a pas de démo propre.

## Requêtes et index

```sh
legio query cities "this='Paris' or __key=DE" --select __key,this --json
legio query orders "cost>=5 and town.id='Paris'" --aggregate sum:cost --group-by town.id
legio query orders "*" --aggregate count
legio index add orders cost sorted
legio index list orders
legio index drop orders cost
```

Dans le shell, `use orders` permet d’omettre la map pour `query`. Les comparaisons
`=`, `!=`, `<`, `<=`, `>`, `>=` acceptent nombres, booléens et chaînes (apostrophes pour les
espaces ou les chaînes numériques). Un littéral décimal (`1.10`) garde sa valeur exacte : il
correspond à un `BigDecimal("1.10")`, et `9007199254740993.0` au seul `long` 9007199254740993. Face à
un `double` (ou un `float`, élargi en `double`), il est d’abord arrondi au `double` le plus proche, comme
`Double.parseDouble` : `amount=0.1` trouve le `double` 0.1, et `this<0.3` exclut le `double` 0.3, comme
`==` et `<` en Java. Un `long` reste comparé exactement, même à un `double`. `and` est prioritaire
sur `or`, sans parenthèses, 32 conditions maximum.
`__key` et `this` désignent la clé et la valeur. Les chemins traversent les clés de Map et les composants
de records. Les classes doivent être disponibles sur les nœuds. Une chaîne JSON reste du texte.
La projection se fait sur le nœud qui reçoit les entrées, en mémoire. Les objets complexes sont rendus par
`toString`. Pour les gros volumes, préférer les agrégations distribuées `count`, `sum:champ` (double),
`avg:champ`, `min:champ`, `max:champ`. Sans agrégat, `--group-by` compte par groupe.

L’opérateur peut ajouter un index `hash` (défaut) ou `sorted`, ou le retirer. Ces changements touchent
les membres de données présents et le nœud contacté. Répéter après une arrivée, un redémarrage ou un échec partiel.
La liste est locale. Les chemins imbriqués de la console utilisent des index de données distincts des
index Java qui acceptent aussi les méthodes. Ces derniers sont affichés avec le préfixe
`java:`. Reprendre ce préfixe pour leur retrait, par exemple `index drop orders java:cost`.

## Arborescences et transferts

```sh
legio upload ./rapport.pdf 2026/rapport.pdf --tree docs
legio download 2026/rapport.pdf ./copie.pdf --tree docs
legio trees --json
```

Dans le shell, `use files docs` sélectionne l’arbre indépendamment de la map.
`--tree` prime pour une commande. Par défaut, `LEGIO_FILE_TREE` vaut `demo`.
`ls [dir]`, `stat chemin`, `cat chemin` (64 Kio), `mkdir dir`, `mv source cible` et
`rm chemin` acceptent aussi `--json`. Les fichiers sont transférés en flux. En cas de coupure,
relancer depuis le début. Un téléchargement passe par un fichier temporaire voisin de sa destination.
Le dépôt utilise l’écriture tout ou rien de Legio. En HTTP, utiliser le jeton opérateur.
Dans la page web, passer par le sélecteur de fichiers pour les échanges locaux.

## Administration du cluster

Dans la fiche du serveur, **Mettre en maintenance** et **Réintégrer le nœud**
fonctionnent directement entre processus locaux du même compte avec les réglages
par défaut. Avec Trusted Nodes, l’autorité désigne le profil de maintenance via
`LEGIO_MAINTENANCE_ADMIN`. Les déploiements par jeton conservent
`LEGIO_MAINTENANCE_SERVERS` et `LEGIO_TOKEN_FILE` dans la console. Le [guide de maintenance](../docs/guides/maintenance.md)
décrit la configuration et le suivi. Quand le dernier contrôle indique `READY`,
les boutons **Arrêter** et **Redémarrer** apparaissent. Chaque action demande
confirmation. Le redémarrage nécessite `legio-server --supervise` et maintient
le serveur en maintenance jusqu’à sa réintégration.

[`doctor [--json]`](../legio-cli/README.md#diagnostic-avec-doctor) vérifie le réseau, les copies,
le stockage, la mémoire hors tas et la configuration en lecture seule. La collecte dure au plus
cinq secondes sur le nœud déjà démarré. Le lanceur `legio-console` rejoint le cluster au démarrage.
Dans Observatory, retrouvez ces contrôles dans la [fiche du membre](../docs/guides/doctor.md).
Pour diagnostiquer sans ajouter de membre, utilisez `legio doctor` par HTTP.

`members` montre les rôles et les attributs, `partitions` les primaires et leurs copies,
`migrations` les transferts, `quorum` les politiques et leur disponibilité. `info` les regroupe.
`metrics` donne les mesures Prometheus du nœud contacté. Ajouter `--json` pour les scripts.

`attribute set zone ouest` publie sur le membre contacté, `attribute get zone` lit sa valeur.
Les attributs sont publics et volatils. Ne jamais y mettre de secret. Les noms `legio.*`
et `http.url` sont réservés. `state` lit la politique. `state FROZEN` suspend les migrations,
`state PASSIVE` suspend aussi les écritures, `state ACTIVE` rétablit le fonctionnement normal.
La diffusion est asynchrone. Contrôler la convergence avant la maintenance.

### Vérifier les liaisons depuis ce membre

Dans la console Java, `network` teste directement chacun des autres membres connus comme
`ALIVE` ou `SUSPECT`, y compris les membres lite. Pour limiter le test à une cible, passez
son identifiant complet affiché par `members --json`. La commande n’accepte aucune adresse
libre. Dans cet exemple, les membres `west` et `east` se découvrent via `hub`.
Pour tester uniquement la liaison de `west` vers `east`, utilisez `network east`.

```text
legio> network
west@10.1.0.2:5701 local SYNCING copies: 1 partitions [2]
2026-12-23T09:30:01.123Z west@10.1.0.2:5701 -> hub@10.1.0.1:5701 ALIVE REACHABLE
2026-12-23T09:30:01.124Z west@10.1.0.2:5701 -> east@10.2.0.2:5701 ALIVE TIMEOUT
network failed: LegioException: 1 of 2 direct probes failed
```

Ici, `west` connaît `east` mais n’a reçu aucune réponse directe à temps. Chaque ligne donne
l’heure de départ en UTC, le sens de la requête, l’état connu au début du diagnostic et le
résultat. La console envoie un seul ping Legio par cible, sans relais ni nouvel essai, avec
le secret et TLS si configurés. Jusqu’à 16 requêtes peuvent être en cours en même temps.

- `REACHABLE` confirme la réponse de la cible. Pour vérifier le sens inverse, lancez
  `network west` depuis la console de `east`.
- `TIMEOUT` indique que le délai `LEGIO_PROBE_TIMEOUT_MS` a expiré. `NO_ACK` indique
  une réponse sans confirmation. `FAILED` donne le type d’erreur de la requête.
- `MEMBER_CHANGED` signale que la cible a changé ou quitté la vue locale avant l’envoi.

La première ligne compte les copies locales en cours de synchronisation et indique jusqu’à
16 partitions concernées. Un membre lite comme `hub` affiche toujours zéro copie locale.
Le code de sortie vaut 3 si un test échoue, 2 pour une cible invalide et 0 en cas de succès
ou sans autre membre à tester.

#### Vérifier le retour à la normale entre deux réseaux

1. Lancez `network` sur chacun des membres de données. Si les deux atteignent `hub` mais que
   `west → east` et `east → west` échouent, vérifiez les adresses annoncées, les routes et les
   ports TCP entre les deux réseaux. Le membre commun permet la découverte sans relayer les
   requêtes ni les copies de partitions.
2. Sur `hub`, lancez `migrations` pour identifier les partitions et les destinataires en attente.
   La commande interroge les membres de données. Une vue incomplète peut masquer des transferts.
3. Après rétablissement de la liaison directe, vérifiez `REACHABLE` dans les deux sens.
   Une réponse peut arriver avant la fin des copies. Attendez que `migrations` affiche `(none)`
   et que `info --json` confirme `"complete":true` et `"redundancy":"SAFE"` sur `hub`.

## Jobs et applications

```sh
legio apps deploy ./tools.jar tools-v1
legio apps list
legio task tools-v1 tools.Report all
legio task tools-v1 tools.Report key orders A
legio job submit nightly tools-v1 tools.Report
legio job status nightly --json
legio cron add noon "0 12 * * *" tools-v1 tools.Report
legio cron list
legio jobs
legio job remove noon
legio apps remove tools-v1
```

Chaque tâche est une classe publique du JAR qui implémente `Mandatum` avec constructeur public
sans argument. Le nom du fichier sans extension sert d’identifiant par défaut. Seules les classes
sont chargées (16 Mio décompressés, 4 096 entrées maximum). Une application existante reste inchangée.
Réserver le déploiement aux JAR de confiance, le code s’exécute avec les droits du processus.
En HTTP, configurer un jeton opérateur explicite pour les soumissions et déploiements.

La cible `member <uuid>` désigne un membre de données. Lire l’UUID complet avec `members --json`.
Les résultats immédiats des tâches sont convertis en texte, y compris dans l’enveloppe JSON.
Les horaires sont en UTC. `service start <id> <app> <classe>` relance la tâche à son retour,
`service list` liste les services. `job remove <id>` retire aussi les tâches récurrentes et
les services. L’interruption est coopérative. Arrêter les inscriptions avant de retirer le JAR.
Toutes ces commandes acceptent `--json`.

### Retrouver un calcul depuis un autre membre

```sh
legio job detach cloture-42 tools-v1 tools.Report read=matin control=exploitation retain-ms=21600000 --json
legio --server "$LEGIO_MORNING_URL" job status cloture-42 --json
legio --server "$LEGIO_MORNING_URL" job result cloture-42 --json
```

Le reçu confirme que le client peut quitter. `read` et `control` acceptent les
identifiants de membres séparés par des virgules. Les trois options sont facultatives.
Consulter le résultat après `SUCCEEDED`. Il peut expirer entre deux lectures.
En cas de réponse perdue, répéter la commande `detach` à l’identique.
`job cancel <id>` tente d’arrêter le calcul et réserve son identifiant.
`job remove <id>` le libère et autorise une nouvelle exécution.
Voir [le contrat partagé](../legio-api/README.md#calcul-détaché).

## État, sauvegarde et restauration

```sh
legio persistence
legio backup nightly --json
legio restore nightly
```

`persistence` affiche la phase de récupération, les membres attendus, les pertes et le journal
du nœud contacté. Les trois commandes acceptent `--json`. Les scripts de sauvegarde et de
restauration qui lisaient le JSON implicite doivent ajouter cette option.
Le nom est relatif à `LEGIO_BACKUP_DIR` sur ce nœud. Utiliser un répertoire vide pour
chaque sauvegarde. Sans nom, `backup` en choisit un en UTC. Seules les maps persistantes
sont concernées. La restauration fusionne les versions. Une suppression plus récente reste effective tant que
sa marque est gardée (`tombstoneTtl`, 10 min par défaut). En HTTP, utiliser le jeton opérateur.

## Jobs Dataset et suivi des étapes

```sh
legio dataset run cities count --json
legio dataset run cities distinct
legio dataset jobs
legio dataset status <id> --json
legio dataset watch <id>
legio dataset outcome <id> --json
```

`run` lance un vrai calcul distribué sur une map partitionnée non chiffrée, attend la fin
et affiche l’identifiant du job et le nombre de valeurs. `distinct` compte les valeurs
distinctes avec redistribution. Les écritures concurrentes peuvent être prises en compte.
Pendant le calcul, utiliser `dataset jobs` dans une autre session pour trouver l’identifiant,
puis `dataset watch` pour voir les tâches de chaque étape toutes les secondes.
Ctrl-C interrompt le suivi. `status` lit un seul état. Les jobs terminés restent visibles
environ dix minutes. Avec `--json`, le suivi écrit un document par ligne.
Les données et les actions sont celles de Legio, aucun code Java à transmettre.

### Repérer une étape lente

Dans **Calculs**, onglet **Jobs**, ouvrez un job et cliquez sur une étape
du graphe pour atteindre la ligne correspondante du plan expliqué. Les flèches suivent les
redistributions. Une jointure peut donc recevoir les sorties de deux étapes. La colonne
**Durée** met en évidence l’étape la plus longue et **Relances** signale les tâches relancées.
Pour essayer sur un seul nœud, lancez `legio-console --ui --data`, tapez `put cities a Paris`,
`put cities b Paris` puis `dataset run cities distinct` et ouvrez **Calculs**.

Les commandes `dataset jobs`, `status` et `watch` affichent les mêmes mesures. Le JSON conserve
les champs de progression et ajoute notamment les champs suivants pour chaque étape.

| Champ | Interprétation |
|---|---|
| `parents`, `explanation` | Identifiants des étapes en amont et texte du plan exécuté selon la numérotation de `explain()`. Les descriptions de sources externes et les valeurs des filtres restent privées. Le texte est limité à 2 048 caractères. |
| `durationMicros` | Temps écoulé pendant les tours de calcul de cette étape sur le coordinateur, en microsecondes. Les tâches parallèles se recouvrent. Les pauses entre tours sont exclues. |
| `shuffleBytes` | Octets des blocs écrits pour redistribution par les tâches retenues, y compris les sorties recalculées. Les blocs lus localement comptent aussi. |
| `receivedBytes` | Octets de ces blocs que les tâches retenues ont lus sur un autre membre. |
| `slowest` | Jusqu’à trois tâches retenues, classées par durée sur le membre exécutant, lectures et écritures incluses. `P7 + 2 autres` désigne un groupe de trois partitions. Un fragment indique une partition scindée. Les indices JSON commencent à zéro. |
| `retries` | Lancements supplémentaires par tâche, copies spéculatives incluses, même si la première tentative finit par gagner. |

En Java, `datasets.jobDiagnostics(id)` renvoie un `Optional<DatasetDiagnostics>`.
Un seul appel fournit la progression habituelle avec `job()` et les mesures de chaque étape
avec `stages().get(stage.id())`. Pour parcourir tous les jobs, utilisez `datasets.jobDiagnostics()`.
Pour suivre uniquement la progression, utilisez `datasets.job(id)` ou `datasets.jobs()`.

Les mesures sont enregistrées à chaque fin de tour et lors du renouvellement du bail. Après une
reprise, le nouveau coordinateur repart du dernier état enregistré. Un tiret indique une mesure
encore indisponible, par exemple pour une étape en attente ou un ancien job. Les champs de mesure
correspondants sont alors absents du JSON.

### Résultat publié

Pour une action dont le client Java a activé la publication avec `Datasets.on(node).publishing(...)`,
utilisez `dataset outcome <id>`. Cette commande affiche l’état de l’action complète après les
éventuelles nouvelles tentatives et la validation de la sortie. Elle distingue `CANCELLED`,
`FAILED`, `SUCCEEDED` et `EXPIRED`. `status` et `watch` suivent les étapes d’une tentative.
Le membre de la console, ou celui du serveur en mode HTTP, doit être autorisé à lire
la publication. La commande ne charge ni n’affiche la valeur du résultat. Après le délai
de conservation et une minute de grâce, l’identifiant devient inconnu.

## Logs récents des membres

Définir `LEGIO_MAINTENANCE_SERVERS` sur la console avec les URL publiées des serveurs de confiance,
séparées par des virgules (HTTPS ou HTTP sur la boucle locale). Fournir dans `LEGIO_TOKEN_FILE`
le jeton opérateur configuré sur ces serveurs avec `LEGIO_HTTP_TOKEN_FILE`.

```text
log tail
log tail --level warn
log tail --member 442f0720 partition --once
log tail --history --level warn
log tail --before 1798761600000 --member 442f0720 partition
```

Entrée termine le suivi interactif. Avec `--once` ou en mode non interactif, la commande lit une seule fois.
Le préfixe du membre doit être unique. Chaque seconde, chaque serveur filtre par domaine et niveau minimal
puis renvoie au plus les 100 dernières lignes correspondantes depuis la lecture précédente
(`GET /cluster/logs/recent`). Une rafale peut donc laisser des trous. Le signe `~` marque une ligne tronquée
(8 Kio maximum). Le tri par heure dépend des horloges des membres.
La console indique les dates des plus anciennes lignes ordinaires et WARN/ERROR disponibles,
ainsi que les membres indisponibles, sans tampon ou sans accès autorisé. Le tampon disparaît
au redémarrage. Cette commande fonctionne sans collecteur OTLP.


Dans **Journal → Logs** de `legio-console --ui`, choisir le niveau minimal, le préfixe du membre
et le domaine. L’actualisation toutes les trois secondes est facultative et s’interrompt lorsque
la page est masquée. La console utilise les mêmes serveurs de confiance et le même jeton que la CLI.

**Historique des alertes** (`--history`) lit une fois les 100 dernières lignes correspondantes
par membre dans `legio-errors.log` et sa rotation, si `LEGIO_LOG_DIR` est configuré.
Pour remonter plus loin, choisir une date locale dans **Avant** ou passer `--before` en millisecondes
depuis l’époque Unix (borne exclusive, implique l’historique). Les lignes de même milliseconde
que la borne sont donc toutes exclues. Une rotation pendant la lecture peut laisser des trous.

### Vues facultatives dans Observatory

La page accepte des [modules locaux de confiance](../docs/guides/observatory-views.md) via `LEGIO_OBSERVATORY_VIEWS`. Aucun module supplémentaire n’est activé par défaut.

## Image Docker

Depuis la racine du dépôt, avec Java 25 et Docker, construisez les deux images Community.

```sh
./gradlew jibDockerBuild
docker run --rm -it -p 127.0.0.1:18080:18080 legio-console:latest
```

Ouvrez la page sur le port 18080 de localhost avec le lien indiqué dans les journaux.
Pour construire sans Docker, remplacez `jibDockerBuild` par `jibBuildTar`.
Chaque module produit son fichier `build/jib-image.tar`.

Utilisez la même version de `ghcr.io/fg1nc/legio` et de
`ghcr.io/fg1nc/legio-console`. Les deux images sont publiées pour Linux amd64 et
arm64 et démarrent avec l’UID et le GID 1000. Pour la bêta publique, épinglez
le tag `0.9.0` sur les deux images.
