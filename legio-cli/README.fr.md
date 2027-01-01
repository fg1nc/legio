<!-- À garder synchronisé avec README.md. -->

# legio-cli

[English](README.md)

Pour créer une autorité, inviter un membre ou retirer son accès, voir
[Trusted Nodes](../docs/guides/trusted-nodes.fr.md) et `legio cluster --help`.
Ces commandes s’exécutent hors du shell. L’administration utilise le registre local
de l’autorité. Seul `join` s’adresse au service d’admission HTTPS.

La commande `legio` interroge un [serveur](../legio-server/README.fr.md) par HTTP, sans rejoindre
le cluster. Donnez une commande pour l'exécuter une fois ou lancez `legio` pour ouvrir un shell.
Le lanceur [`legio-console`](../legio-console/README.fr.md) rejoint le cluster et exécute les mêmes
commandes sur son propre nœud.

Le module `io.fginc.legio.cli` contient les commandes partagées. Il dépend de
[`legio-nuntius`](../legio-nuntius/README.fr.md) pour HTTP, de Gson pour les diagnostics JSON,
de [`legio-render`](../legio-render/README.fr.md) à l’exécution pour les sorties,
de Picocli pour les arguments et de JLine pour le terminal. Le jar JLine
fournit les métadonnées GraalVM de ses fournisseurs de terminal. Le module est publié avec
`legio-console` pour que les applications puissent résoudre cette dépendance. Pour utiliser la
commande seule, installez le script ou le binaire natif ci-dessous.

## Installer

```bash
./gradlew devInstall                    # JVM : relie build/install/legio/bin/legio dans ~/.local/bin
./gradlew :legio-cli:installDist        # JVM seul : legio-cli/build/install/legio/bin/legio
```

Binaire natif, avec une GraalVM qui a `native-image` (25 ou plus récente) ; Gradle tourne sur
n'importe quel JDK 25+, la GraalVM n'est désignée que par `GRAALVM_HOME`. Pour l'installer avec
[sdkman](https://sdkman.io) sans en faire le JDK par défaut :

```bash
sdk list java | grep -i graalce          # versions GraalVM CE disponibles
sdk install java 25.2.4-graalce          # une 25.x ou plus récente ; répondre n à « set as default »
export GRAALVM_HOME=~/.sdkman/candidates/java/25.2.4-graalce   # dans ~/.zshrc pour la garder
```

Puis (environ 1 min 20, 2 Go de mémoire) :

```bash
./gradlew devInstall -Pnative           # compile et relie le binaire natif comme commande legio,
                                        # et legio-server et legio-console avec leur propre Java
./gradlew :legio-cli:nativeCompile      # ou compile seulement : legio-cli/build/native/nativeCompile/legio
```

Sans `-Pnative`, `devInstall` remet les scripts JVM. Sous Linux, `native-image` demande aussi un
compilateur C (`gcc`, paquets `build-essential` et `zlib1g-dev` sous Debian/Ubuntu) ; sous macOS,
les outils en ligne de commande de Xcode (`xcode-select --install`).

Sans `GRAALVM_HOME`, le plugin prend le `native-image` de `JAVA_HOME`. Le build ordinaire
(`./gradlew build`) ne lance jamais `native-image` et ne demande pas de GraalVM. Le binaire vise
toute machine de son architecture (`-march=compatibility`) ; il ne se compile que pour la plateforme
où il est construit. Les releases GitHub joignent `legio-<version>-<os>-<arch>[.exe]` pour macOS
arm64, Linux x64 et arm64, Windows x64.

## Shell

Lancez `legio` ou `legio shell`. Pour joindre un autre nœud, indiquez par exemple
`legio --server http://localhost:8081 shell`. Le serveur et le jeton sont fixés au lancement.

```text
legio> use cities
legio:cities> put FR Paris
legio:cities> put US "New York"
legio:cities> put countries FR France
legio:cities> get FR
Paris
legio:cities> get countries FR
France
legio:cities> quit
```

- Sans sélection, indiquez la map dans chaque `put`, `get` ou `del`. Après `use`, une map explicite
  s'applique à la commande seule. Entourez les valeurs de plusieurs mots de guillemets doubles.
- Tab complète les commandes et les noms de maps lisibles renvoyés par le serveur. Commencez par
  un guillemet pour un nom contenant des espaces. Une map nouvelle peut être saisie directement.
- Les flèches et Ctrl-R parcourent l'historique partagé dans `~/.legio_history`. Les lignes contenant
  `--token` en sont exclues. Les valeurs tapées dans `put` peuvent y figurer. Sur POSIX, JLine crée ce
  fichier avec les droits `0600`. Si le fichier est accessible au groupe ou aux autres, ou si le
  chemin est un lien symbolique, l’historique de la session reste en mémoire et un avertissement
  le dit une fois sur la sortie d'erreur (`History not saved: ~/.legio_history is readable or
  writable by others (chmod 600 to save it again).`). Le fichier existant et ses permissions restent
  inchangés.
- `help` liste les commandes et `help get` donne la syntaxe de `get`. Ctrl-C efface la ligne.
  Ctrl-D, `exit` ou `quit` termine la session.
- Avec une entrée redirigée, les commandes s'enchaînent sans invite ni historique. Les erreurs
  n'arrêtent pas la lecture. La dernière commande non vide fixe le code de sortie, y compris
  `quit` qui renvoie 0. Le raccourci `put … -` est réservé au mode ponctuel.

```bash
printf 'use cities\nput FR Paris\nget FR\n' | legio shell
```

## Structures distribuées

Ces commandes utilisent toujours le nom indiqué, même après `use`. Elles acceptent `--json`
et s'exécutent de la même façon sur le membre embarqué et par HTTP.

```bash
legio counter add ventes 8
legio counter add ventes -2       # 6
legio counter get ventes
legio set add tags bleu
legio set list tags --json        # ["bleu"]
legio set remove tags bleu
legio queue offer jobs "lot 42"   # true
legio queue peek jobs             # lot 42
legio queue size jobs             # 1
legio queue poll jobs --wait 5    # retire lot 42, attend au plus 5 s si nécessaire
legio topic publish actu "ouvert" --capacity 128
legio id
```

| Commande | Résultat |
|---|---|
| `counter add <nom> <delta>`, `counter get <nom>` | Nouvelle valeur après ajout d'un entier signé sur 64 bits, ou valeur locale actuelle |
| `set add <nom> <texte>`, `set remove <nom> <texte>` | `true` si l'ensemble local a changé |
| `set list <nom>` | Éléments triés, un par ligne ou tableau JSON |
| `queue offer <nom> <texte>` | `true` si l'élément entre dans la file, `false` si elle est pleine |
| `queue peek <nom>`, `queue poll <nom> [--wait <secondes>]` | Premier élément, conservé par `peek` et retiré par `poll`. Attente de 0 à 300 secondes, zéro par défaut |
| `queue size <nom>` | Nombre d'éléments |
| `topic publish <nom> <texte>` | Numéro du message, à partir de zéro |
| `id` | Identifiant triable, strictement croissant sur un même membre |

Réservez les files, les ensembles et les topics de la console aux chaînes de caractères.
Le compteur et l'ensemble convergent entre membres après une coupure. La capacité de la file
(2147483647 par défaut, comme `Legio.queue(nom)`) ou du topic (128) se fixe au premier accès,
y compris une consultation de file. Pour la changer à la création, ajoutez `--capacity 32`
à chaque commande portant sur cette structure. Le cœur refuse une capacité différente.
Chaque modification transfère tout le contenu. Utilisez de petits volumes.

Sur file vide, `peek` et `poll` renvoient le code 1, avec sortie vide ou `null` en JSON.
Une chaîne vide dans la file donne le code 0. Le délai réseau s'ajoute à celui de `poll`.
Si la connexion coupe pendant une écriture ou un retrait, l'opération a pu aboutir.
Le serveur exige le droit `rw` pour `poll`, `offer`, les modifications et la publication.
Pour les détails, voir les [routes HTTP](../legio-server/README.fr.md#structures-distribuées).

## Événements en direct

Lancez une écoute dans un terminal et écrivez depuis un autre. Ctrl-C arrête l’écoute.
Dans le shell interactif, vous retrouvez l’invite et la sélection de map.

```bash
legio watch cities FR --json
# Dans un autre terminal
legio put cities FR Paris
legio put cities FR Lyon
legio del cities FR
```

```json
{"type":"ADDED","key":"FR","oldValue":null,"newValue":"Paris"}
{"type":"UPDATED","key":"FR","oldValue":"Paris","newValue":"Lyon"}
{"type":"REMOVED","key":"FR","oldValue":"Lyon","newValue":null}
```

- `watch <map> [clé]` suit les changements futurs d’une map partitionnée, y compris les expirations
  et évictions. Après `use cities`, `watch` seul suit toute la map. Avec un argument, il désigne
  toujours une map. Les clés et les valeurs doivent être des chaînes.
- `subscribe <topic> [--capacity N]` lit les messages encore disponibles, puis les suivants.
  Essayez `legio subscribe actu` et `legio topic publish actu "ouvert"`. Utilisez la capacité
  du topic (128 par défaut). Chaque nouvelle commande reprend au plus ancien message conservé.
- `--json` produit un objet par ligne. Le message numéro 0 donne par exemple
  `{"type":"MESSAGE","sequence":0,"message":"ouvert"}`. Les retours à la ligne sont échappés.

Pendant une même commande, le client HTTP se reconnecte après une coupure. Un topic reprend
au message suivant. Si des messages ont été écrasés, `EventsLost` indique combien, puis la
lecture continue. Pour une map, chaque reconnexion signale une perte possible car les événements
ne sont pas rejouables. Relisez la clé avec `get` ou la map avec `list` pour actualiser votre état.
La valeur -1 indique une partition ou un nombre inconnu. Voir le [protocole SSE](../legio-server/README.fr.md#événements-en-direct).

## Mode ponctuel

```bash
export LEGIO_SERVER=http://192.168.0.10:8080
legio put cities FR Paris
legio get cities FR                     # Paris
echo Zürich | legio put cities CH -     # valeur lue sur l'entrée standard
legio del cities FR
legio info                              # état du cluster en tableau ; --json pour le JSON de /info
legio apps                              # applications déployées ; --json pour le JSON
legio undeploy billing-v1               # retire une application (code 1 si inconnue)
legio backup nightly                    # sauvegarde les maps persistantes sous LEGIO_BACKUP_DIR du serveur
legio restore nightly                   # restaure cette sauvegarde
legio get cities XX || echo "absente ($?)"
```

| Commande | Effet | Sortie standard |
|---|---|---|
| `put <map> <clé> <valeur>` | écrit la valeur ; `-` la lit sur l'entrée standard | rien |
| `get <map> <clé>` | lit la valeur | la valeur et un saut de ligne |
| `del <map> <clé>` | supprime l'entrée | rien |
| `info [--json]` | état du cluster (`GET /info`, jeton opérateur si l'authentification est active) | tableau texte, ou JSON |
| `apps [--json]` | applications déployées (`GET /applications`, jeton opérateur si l'authentification est active) | tableau `ID CLASSES BYTES DEPLOYED`, rien sans application ; ou JSON |
| `undeploy <id>` | retire une application (`DELETE /applications/<id>`, jeton opérateur) | rien |
| `backup [nom]` | sauvegarde les maps persistantes sous `LEGIO_BACKUP_DIR` du serveur interrogé (`POST /cluster/persistence/backup`, jeton opérateur) ; nom par défaut `backup-<heure UTC>` | résumé ou JSON avec `--json` |
| `restore <nom>` | restaure une sauvegarde de ce répertoire (`POST /cluster/persistence/restore`, jeton opérateur) | résumé ou JSON avec `--json` |
| `help`, `-h`, `--help` | aide | l'aide |
| `--version`, `-V` | édition, version, date de build, JVM ou exécutable natif, système | `legio <version>`, puis la bannière |

`legio help put` ou `legio put --help` liste les arguments et les options d'une commande.

Les options vont avant ou après la commande ; `--option valeur` ou `--option=valeur`. `--` termine les
options : `legio put m k -- -5` écrit `-5`. Seul le résultat va sur la sortie standard ; une erreur
est une ligne `legio: …` sur la sortie d'erreur.

**Valeurs.** Texte UTF-8, quelle que soit la locale. `get` ajoute un saut de ligne final (comme
l'API HTTP) ; `put -` lit l'entrée standard jusqu'au bout et retire un seul saut de ligne final
(`\n` ou `\r\n`). Ainsi `echo Paris | legio put m k -` écrit `Paris`, et `legio get a k | legio put b
k -` copie une valeur telle quelle, saut de ligne final compris. Pour écrire une valeur qui finit par
un saut de ligne depuis l'entrée standard, ajoutez-en un second.

Lorsque la sortie va vers un terminal, les caractères de contrôle des valeurs sont affichés sous
forme visible, par exemple `\u001b` pour Échap : `get` (sauts de ligne compris), et aussi `list`,
`keys`, `query`, `queue poll` et `peek`, `set list`, `cat`, `watch` et `subscribe` (sauts de ligne
et tabulations gardés). Une valeur stockée ne peut donc ni déplacer le curseur, ni renommer la
fenêtre, ni écrire dans le presse-papiers. Cette protection vaut aussi si l’entrée est redirigée.
Une sortie vers un fichier ou un tube conserve le texte original.

## Maps

Les mêmes commandes fonctionnent en HTTP et sur un membre embarqué. Dans cet exemple,
la deuxième insertion laisse la valeur initiale en place. Le remplacement suivant réussit.

```bash
legio put cities FR Paris --ttl 60 --consistency ONE
legio putIfAbsent cities FR Lyon          # false
legio replace cities FR Lyon              # true
legio contains cities FR                  # true
legio size cities
legio keys cities fr --limit 20 --offset 0
legio list cities --json
legio maps
legio stats cities --json
legio put cities FR Tours --replicated
legio get cities FR --replicated          # Tours
legio get cities FR                       # Lyon
```

- `use cities` permet ensuite `stats`, `size`, `list`, `keys`, `contains FR` ou `replace FR Lille`.
  Pour filtrer `keys` ou `list`, indiquez le nom puis le motif, même après `use`. Un argument
  seul désigne toujours la map. Le motif est une sous-chaîne de la clé, sans distinction de casse.
- Les pages sont triées par clé et commencent à `--offset 0`. La limite par défaut est 50,
  réglable de 1 à 500. Chaque page relit la map entière. En cas de modifications entre deux
  appels, une clé peut manquer ou réapparaître. Les maps partitionnées affichent une description
  des objets et signalent les valeurs chiffrées. Utilisez des chaînes pour les opérations par clé.
- `maps` donne les statistiques des maps partitionnées visibles et connues du cluster.
  Une map vide peut en être absente. `stats` détaille les compteurs cumulés sur les membres.
- `put --ttl` prend un nombre entier de secondes de 0 à 2147483647. Zéro désactive
  l'expiration. Sans option, la durée de la map s'applique, y compris pour `replace`.
  `putIfAbsent` insère si la clé est absente, `replace` écrit si elle est présente.
  Chacun affiche `true` si l'écriture a eu lieu et `false` sinon, avec le code 0 dans les deux cas.
- `--consistency ONE|QUORUM|ALL|AVAILABLE` vaut pour une seule commande parmi `put`, `get`, `del`,
  `contains`, `putIfAbsent` et `replace`. Après une erreur de réplication, vérifiez l'état
  avant de réessayer car certaines copies peuvent déjà avoir accepté l'écriture.
- `--replicated` vise la copie locale d'une map répliquée distincte de la map partitionnée
  du même nom. La propagation est asynchrone. Utilisez des chaînes et les commandes
  `put`, `get`, `del`, `contains`, `size`, `keys`, `list` ou `clear`, sans durée ni cohérence.
- **`clear cities` supprime toutes les entrées** de la map désignée. En HTTP avec
  authentification, seul l'opérateur peut le faire. Le préfixe `__legio` est réservé.
- `--json` produit un document par commande. Pour les pages, `matched`, `offset` et `limit`
  accompagnent `keys` ou `entries`. Pour `get`, la valeur est une chaîne JSON. `put`, `del`
  et `clear` renvoient `true` en cas de succès. Une clé absente pour `get` ou `del` donne
  `null` et le code 1.

## Codes de sortie

| Code | Sens |
|---|---|
| `0` | fait |
| `1` | clé absente (`get`, `del`) ou application inconnue (`undeploy`) ; sortie vide par défaut |
| `2` | ligne de commande invalide, ou entrée standard illisible ou hors UTF-8 ; le serveur n'est pas contacté |
| `3` | serveur injoignable, erreur du serveur ou diagnostic incomplet hors refus du jeton |
| `4` | jeton refusé : absent ou inconnu (401), ou sans le droit (403) |
| `5` | `doctor` a terminé ses contrôles et détecté au moins une anomalie |
| `6` | `job result` : le calcul a échoué ou a été annulé et n’a pas de résultat ; son erreur va sur la sortie d’erreur |
| `7` | `workflow check` et `workflow submit` : le fichier ou une valeur est à corriger ; rien n’est lancé |

## Configuration

| Option | Variable | Défaut | Rôle |
|---|---|---|---|
| `--server <url>` | `LEGIO_SERVER` | `http://localhost:8080` | API HTTP d'un nœud, `http://` ou `https://` |
| `--token-file <fichier>` | `LEGIO_TOKEN`, sinon le fichier `LEGIO_TOKEN_FILE` | aucun | fichier du jeton envoyé en `Authorization: Bearer`. Vers une autre machine en `http://`, la CLI avertit que le jeton passe en clair : utilisez HTTPS |
| `--token <jeton>` | | | le jeton lui-même, visible des autres utilisateurs (`ps`) : préférez `--token-file` ou les variables |

L'option l'emporte sur la variable ; une variable vide compte comme absente. Délais de Nuntius :
5 s de connexion, 30 s par requête, 2 s pour la complétion. En HTTPS, le certificat du serveur doit être reconnu par les
autorités du JDK (ou du binaire natif, qui embarque celles de la GraalVM de construction).

## Voir aussi

[Référence](../docs/REFERENCE.fr.md#ligne-de-commande) · [`legio-nuntius`](../legio-nuntius/README.fr.md) ·
[`legio-server`](../legio-server/README.fr.md) (API HTTP, jetons et droits)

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

Les espaces du chemin font partie du nom, même au début ou à la fin. Entourer le chemin de
guillemets pour les conserver, par exemple `legio download "rapport " ./copie --tree docs`.

Dans le shell, `use files docs` sélectionne l’arbre indépendamment de la map.
`--tree` prime pour une commande. Par défaut, `LEGIO_FILE_TREE` vaut `demo`.
`ls [dir]`, `stat chemin`, `cat chemin` (64 Kio), `mkdir dir`, `mv source cible` et
`rm chemin` acceptent aussi `--json`. Les fichiers sont transférés en flux. En cas de coupure,
relancer depuis le début. Un téléchargement passe par un fichier temporaire voisin de sa destination,
qui ne remplace la destination qu’une fois complet, par un déplacement atomique quand le système le
permet. En HTTP, la taille reçue est comparée à `Content-Length`. Un serveur plus ancien qui ne
l’envoie pas fait refuser le téléchargement : mettre à jour le serveur avant le client.
Le dépôt utilise l’écriture tout ou rien de Legio. En HTTP, utiliser le jeton opérateur.
Dans la page web, passer par le sélecteur de fichiers pour les échanges locaux.

## Administration du cluster

Pour [évacuer un serveur](../docs/guides/maintenance.fr.md), ciblez son URL avec
`--server` et fournissez le jeton opérateur avec `--token-file`. Relevez l’UUID et
la génération avec `legio maintenance status`. Pour [simuler le retrait](../docs/guides/maintenance-simulation.fr.md)
sans interrompre les écritures, exécutez `legio maintenance preview <uuid> <génération>`.
Pour évacuer le serveur, lancez `legio maintenance start <uuid> <génération>`.
Une fois prêt, il peut redémarrer avec une [autre mémoire Java](../docs/guides/maintenance.fr.md#changer-la-mémoire-java) :
`legio maintenance restart <uuid> <génération> --heap=8g`.
Une fois `READY`, choisissez entre `stop`, `restart` avec supervision ou `resume`
avec les mêmes arguments. Après redémarrage, utilisez la nouvelle génération pour `resume`.

`members` montre les rôles et les attributs, `partitions` les primaires et leurs copies,
`migrations` les transferts, `quorum` les politiques et leur disponibilité. `info` les regroupe.
`metrics` donne les mesures Prometheus du nœud contacté. Ajouter `--json` pour les scripts.
Comme dans `info --json`, `offHeap` vaut `null` si le membre ne stocke aucune map hors tas.
Sinon, cet objet expose `usedBytes`, `reservedBytes` et `maxBytes` en octets. Sans limite configurée,
`maxBytes` vaut `null`.

`attribute set zone ouest` publie sur le membre contacté, `attribute get zone` lit sa valeur.
Les attributs sont publics et volatils. Ne jamais y mettre de secret. Les noms `legio.*`
et `http.url` sont réservés. `state` lit la politique. `state FROZEN` suspend les migrations,
`state PASSIVE` suspend aussi les écritures, `state ACTIVE` rétablit le fonctionnement normal.
La diffusion est asynchrone. Contrôler la convergence avant la maintenance.

### Diagnostic avec doctor

```sh
legio doctor
legio --server https://noeud.example.org doctor --json
./gradlew demo -Pdemo=doctor  # une copie manque, puis un second nœud la reçoit
```

`legio doctor` effectue deux lectures en parallèle avec un délai total de cinq secondes pour
la collecte. Il faut un jeton opérateur si l’authentification est active. Utilisez `LEGIO_TOKEN_FILE`.
Le rapport exclut les noms du cluster et des maps, les attributs des membres, les URL,
les jetons et le contenu des erreurs du serveur.

| Contrôle | Ce que vérifie la commande |
|---|---|
| `network` | Nœud prêt, nombre de membres vivants et suspects dans sa vue locale |
| `copies` | Redondance demandée, partitions et blocs de fichiers à risque, absence de membre de données |
| `storage` | Octets des copies locales, phase de récupération et partitions persistantes perdues sur le nœud |
| `memory` | Mémoire hors tas des maps de chaque membre. Alerte dès que les entrées utilisent 90 % de la limite d’un membre. Sans limite, la consommation contribue au total sans déclencher cette alerte |
| `configuration` | Quorums manquants, placement dégradé et topologie partiellement déclarée |

Les copies et la mémoire proviennent de `GET /info`. Si des membres ne répondent pas,
ces deux contrôles restent indisponibles. Les trois autres utilisent `GET /cluster/metrics?format=json`.
Les deux vues peuvent évoluer entre les lectures. Le diagnostic ne mesure ni les liaisons
entre toutes les paires de membres, ni le tas JVM, ni l’espace disque libre.

Pour un script, lisez le code de sortie et le champ `status` du document produit sur la sortie
standard avec `--json`. L’objet `checks` contient les cinq contrôles, chacun avec son propre
`status` (`OK`, `DEGRADED` ou `UNAVAILABLE`) et un `message` destiné à la lecture humaine.

- `0` / `OK` indique que tous les contrôles ont réussi.
- `5` / `DEGRADED` indique une collecte complète avec au moins une anomalie.
- `3` / `INCOMPLETE` indique une information manquante, invalide ou hors délai. Un refus
  HTTP 401 ou 403 donne `4` / `INCOMPLETE`. Même dans ces deux cas, consultez par exemple
  `checks.copies.status` pour retrouver les anomalies détectées par les contrôles disponibles.
- `2` signale une erreur d’utilisation avant la collecte, sans rapport.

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
Pour un calcul `FAILED` ou `CANCELLED`, `job result` écrit son erreur et sort avec le code 6.
En cas de réponse perdue, répéter la commande `detach` à l’identique.
`job cancel <id>` tente d’arrêter le calcul et réserve son identifiant.
`job remove <id>` le libère et autorise une nouvelle exécution.
Voir [le contrat partagé](../legio-api/README.fr.md#calcul-détaché).

### Lancer un lot durable

Un lot durable applique une classe de votre JAR à chaque indice d’une plage. Il survit à l’arrêt de
tous les serveurs. Aucune application Java à écrire ni à garder ouverte, hormis la classe de calcul.

```sh
legio batch freeze positions as=positions/2026-12-24
legio batch submit cloture-42 exemple.Scenario 0 100000 resultats-42 \
  jar=./calcul.jar jar=./taux.jar param.graine=42 source=positions/2026-12-24
legio batch status cloture-42
legio batch result cloture-42
legio batch remove cloture-42
```

`batch freeze` copie la map `positions` sous un nom définitif. Arrêter ses écritures le temps de la
copie. Répéter la commande rend la même copie. Si la map a changé depuis, le nom est refusé.

`batch submit` envoie les JAR, puis la demande. Les indices vont de 0 inclus à 100 000 exclu et les
résultats arrivent dans la map persistante `resultats-42`, vide et réservée à ce lot.

| Option | Défaut | Rôle |
|---|---|---|
| `jar=<fichier>` | obligatoire | Le JAR de l’application, puis un `jar=` par dépendance, sans Legio |
| `param.<nom>=<texte>` | aucun | Valeur d’un composant de la classe |
| `source=<copie>` | aucune | Une copie faite par `batch freeze`, lue sous le nom de sa map d’origine. Répétable |
| `read=B,C` et `control=A` | le serveur contacté | Membres autorisés à lire ou à piloter le lot |
| `retain-ms=<durée>` | 24 heures | Conservation du résultat après la fin |
| `packets=n` | 4 | Paquets en cours à la fois |
| `bytes=n` | 4 000 000 | Octets réservés à ces paquets |
| `packet-bytes=n` | 500 000 | Taille maximale d’une réponse |

La classe est un `record` dont les composants sont les paramètres. Voir
[son écriture et la configuration des serveurs](../legio-batch/README.fr.md#lancer-sans-application-java).

**Si le cluster entier s’arrête**, relancer les serveurs suffit : le calcul continue seul après le dernier
segment validé. Si la réponse à `batch submit` se perd, relancer la même commande. Le reçu d’origine
revient avec `already accepted`. Une commande différente sous le même identifiant est refusée.

Après [`legio restore`](#état-sauvegarde-et-restauration) sur des machines vierges, relancer la commande de
chaque lot inachevé. Il reprend au dernier segment de la sauvegarde. Arrêter d’abord l’ancien cluster.

`batch status` montre ce qui est enregistré sur disque et [ce qu’un arrêt coûterait](../legio-batch/README.fr.md#suivre-un-lot-et-mesurer-le-risque).
`batch result` et `batch remove` sont les mêmes commandes que `job result` et `job remove`. Les adresser au serveur qui a accepté le lot, ou à un membre nommé dans
`read` ou `control`. `batch freeze` et `batch submit` exigent le jeton opérateur. Toutes acceptent `--json`.

### Lancer un workflow décrit dans un fichier

```sh
legio workflow check ventes.yaml day=2026-12-31
legio workflow submit ventes.yaml day=2026-12-31
legio workflow status ventes-2026-12-31
```

Le fichier est lu sur votre machine, puis contrôlé et lancé par le serveur. Après son nom viennent les valeurs de ses
paramètres, en `nom=valeur`. S’il y a des fautes, la commande les donne toutes, une par ligne, avec le code 7 :

```
legio: line 20, step 'grosses': in 'montnat > ${seuil}', unknown column 'montnat': did you mean 'montant'?
```

`submit` rend la main dès que le cluster a pris le workflow en charge. Relancer la même commande rend le même reçu, avec
`already accepted`, sans refaire le calcul. Il faut le jeton opérateur ou le droit `workflow`. Les trois commandes
acceptent `--json`.

Voir [comment écrire le fichier et préparer les serveurs](../docs/guides/workflow-files.fr.md).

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
`outcome` lit le [résultat publié](../legio-console/README.fr.md#résultat-publié) d’un job, et
`status --json` donne les champs qui servent à [repérer une étape lente](../legio-console/README.fr.md#repérer-une-étape-lente).
