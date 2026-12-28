# SQL Studio depuis `legio-server`

**Décision du 26 décembre 2026.** SQL Studio reste dans `legio-console --ui`. `legio-server` continue
d’exécuter les requêtes préparées ailleurs et ne reçoit pas de texte SQL.

[Pourquoi](#pourquoi) · [Que faire aujourd’hui](#que-faire-aujourdhui) · [Options](#options-comparées) ·
[Règles d’un futur accès](#règles-dun-futur-accès) · [Quand rouvrir](#quand-rouvrir-la-question)

## Pourquoi

1. **La page du serveur ne sait pas reconnaître un utilisateur.** Sans jeton configuré, l’API n’identifie personne : la
   question « qui a le droit ? » n’a pas de réponse. Avec un jeton, le navigateur ne peut pas l’envoyer lui-même, car la page
   [n’a pas de formulaire de connexion](../README.md#console-web). Il faut un proxy qui ajoute l’en-tête. Ouvrir SQL demande donc
   d’abord une connexion à la page, un chantier plus large que SQL.
2. **Le serveur doublerait ses risques pour un écran.** Calcite et ses dépendances ajoutent 46 fichiers `.jar` à des membres qui
   stockent les données, à suivre pour les failles de sécurité. Préparer et garder des résultats prend aussi leur mémoire.
3. **La console couvre le besoin connu.** Elle a déjà une session, des limites et une adresse locale. Aucune demande connue
   ne décrit un usage qui exige de passer par le serveur.

Coût mesuré pendant la 1.3 (macOS ARM64, Temurin 25.0.5.1), avec un nœud qui a les fichiers de `legio-server` :

| | Sans Calcite | Avec Calcite |
|---|---|---|
| Fichiers `.jar` du serveur | 34, soit 4,9 Mo | 80, soit 34,4 Mo |
| Classes en mémoire (metaspace) | 22 Mo | 40 Mo après une première requête |
| Préparer une requête | impossible (`NoClassDefFoundError`) | 230 ms la première fois, moins de 1 ms à la 200ᵉ |

Le temps de préparation n’est donc pas un obstacle. Le poids et la surface à surveiller le sont davantage.

## Que faire aujourd’hui

- **Depuis un poste qui atteint les membres.** `legio-console --ui`, puis **Calculs → SQL Studio**. Le
  [guide](../legio-console/README.md#sql-studio) décrit les tables et les limites.
- **Depuis un poste qui ne les atteint pas.** Lancez la console sur une machine du réseau des membres, avec
  `--ui --ui-port 8090 --no-browser`. Ouvrez un tunnel (`ssh -L 8090:127.0.0.1:8090 machine`), puis l’adresse affichée.
- **Depuis une application.** `LegioSql.on(DatasetClient.connect(node))` [prépare la requête](guides/modules.md#exemple--du-sql-dans-une-application)
  chez elle et la fait exécuter par les serveurs.

**Limite.** Dans ces trois cas, celui qui prépare la requête est un membre du cluster : il lui faut le secret du cluster, et il a
accès à toutes les données. Il n’existe pas d’accès SQL restreint à quelques tables. Il n’y a pas non plus d’image Docker de la
console pour Kubernetes.

## Options comparées

| Option | Pour | Contre |
|---|---|---|
| **Console seule** (retenue) | Rien à construire. Le serveur reste en consultation | Il faut rejoindre le cluster |
| **Module facultatif** du serveur | Seuls les serveurs choisis portent Calcite. Même installation que [`legio-otlp`](../legio-otlp/README.md) : un dossier `drivers` | Connexion, droits et limites à construire. Écran et préparation à sortir de `legio-console` |
| **Calcite inclus** dans le serveur | Rien à installer | Mêmes travaux, et chaque serveur pèse 30 Mo de plus même sans SQL |
| **Préparation confiée à un autre membre** | Le serveur reste léger | Mêmes travaux, plus un protocole interne, un membre à garder en marche et une panne de plus à expliquer |

Si l’accès est retenu un jour, ce sera par le **module facultatif**.

## Règles d’un futur accès

Rien n’est implémenté.

### Qui peut interroger quoi

- **Fermé par défaut.** Il faut à la fois le module, un réglage explicite et `LEGIO_HTTP_TOKEN`. Sans jeton, la réponse est 403, même
  depuis la machine du serveur, comme pour [lancer une tâche](../legio-server/README.md#calcul-et-coordination-portables).
- **L’opérateur seulement, au début.** Il lit déjà toutes les maps et tous les fichiers, et peut déployer du code. Les tables JDBC
  seraient un droit nouveau : le serveur ne propose que les bases déclarées par son administrateur.
- **Les clients nommés, dans un second temps.** Une jointure coûte bien plus au cluster que la lecture d’une map : il faudrait un
  droit SQL distinct, **en plus** de `read=` sur chaque map citée. Les fichiers et les bases leur restent fermés, faute de règle pour les nommer.
- **Un seul contrôle, avant toute lecture.** Il porte sur chaque table de la requête, des deux côtés d’une jointure, et
  précède l’ouverture des fichiers, des schémas et des bases. **Expliquer**, **Exécuter**, la liste des tables et leurs colonnes passent tous
  par lui. Une table interdite donne la même réponse qu’une table absente.
- **Chacun ses requêtes.** Seul leur auteur lit leur résultat ou les annule. Le journal d’audit note l’identité et l’action, jamais le texte SQL.

La console ne peut pas être reprise telle quelle : elle ouvre les tables trouvées dans le texte avant que Calcite ne valide la requête.
C’est sans conséquence quand la session a tous les droits, pas ici.

### Combien de requêtes

| Limite | Valeur de départ proposée |
|---|---|
| Par session | 1 requête |
| Par serveur | 2 requêtes, **Expliquer** compris. Au-delà, réponse 429 sans file d’attente |
| Durée | 30 s, **préparation comprise** |
| Résultat | 200 lignes et 1 Mio, effacé au bout de 10 minutes |

La limite s’applique à chaque serveur : trois serveurs ouverts au SQL acceptent six requêtes. N’installer le module que sur un
serveur donne une limite pour tout le cluster. Dans la console, les 30 s ne commencent qu’après la préparation, et **Expliquer** n’est pas limité.

### URL

**Refusées.** Le serveur ouvrirait l’adresse depuis son réseau, et pourrait atteindre des services internes que l’utilisateur
ne voit pas. Une liste d’hôtes permis ne suffit pas seule, car une adresse peut rediriger vers une autre. Pour lire un fichier distant,
déposez-le d’abord dans `legio:/`.

### Arrêt du serveur

- **Le résultat est perdu.** Il n’existe que dans la mémoire du serveur interrogé. Ni la requête ni le résultat ne sont enregistrés.
- **Arrêt normal.** Le serveur annule ses requêtes avant de quitter le cluster.
- **Panne.** La page dit que la requête est perdue et garde son texte. **Rien n’est relancé tout seul.** Il reste à vérifier, par un
  essai, que les tâches en cours s’arrêtent sur les autres membres.
- **Plusieurs serveurs derrière une adresse.** Le suivi doit revenir au serveur qui a reçu la requête. Un autre répond 410,
  comme pour les [sessions CP](../legio-server/README.md#calcul-et-coordination-portables).

## Quand rouvrir la question

Quand un utilisateur réel doit écrire du SQL **sans pouvoir être membre du cluster**, par exemple un analyste limité à quelques tables.
Il faudra alors, dans cet ordre, une issue pour chaque étape :

1. la connexion à la page de `legio-server` ;
2. le module facultatif, réservé à l’opérateur, avec les limites ci-dessus ;
3. le droit SQL des clients nommés, si le besoin est confirmé.
