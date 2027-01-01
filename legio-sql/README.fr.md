<!-- À garder synchronisé avec README.md. -->

# legio-sql

[English](README.md)

Requêtes SQL sur les datasets de Legio (module JPMS `io.fginc.legio.sql`). [Apache Calcite](https://calcite.apache.org/)
analyse la requête, vérifie les noms et les types, puis en tire un plan relationnel. Legio traduit ce plan en
opérations [Dataset](../docs/reference/datasets.fr.md#datasets), qui s’exécutent sur le cluster.

Pour préparer une requête à distance, installez `legio-sql` et
[`legio-dataset-client`](../legio-dataset-client/README.fr.md) sur le demandeur.
Utilisez `LegioSql.on(DatasetClient.connect(node))`. Le client planifie avec
Calcite et suit le plan exécuté sur le cluster.

Ajoutez `legio-sql` et [`legio-dataset`](../legio-dataset/README.fr.md#placer-une-étape)
sur les exécuteurs SQL. Activez `service(Datasets.SERVICE)`
pour y annoncer `dataset.sql@1`. Dans cet exemple, le membre qui prépare la
requête et les exécuteurs qui lisent les ventes ont aussi besoin de
[`legio-files`](../legio-files/README.fr.md) et de `service(LegioFiles.SERVICE)`.
Le module SQL apporte le connecteur Parquet.

```java
SqlSchema orderSchema = SqlSchema.of(
        new SqlColumn("id", SqlType.BIGINT),
        new SqlColumn("city", SqlType.VARCHAR));

LegioSql sql = LegioSql.on(Datasets.on(node))
        .withTable("sales", ParquetSource.of("legio:/data/sales"))   // colonnes lues dans les fichiers
        .withMap("orders", orderSchema, "orders");                   // map dont les valeurs sont des Row

SqlDataset large = sql.query("""
        SELECT id, amount * 2 AS twice
        FROM sales
        WHERE city = 'Lyon' AND amount > 100
        """);
large.schema();                             // id BIGINT, twice DOUBLE
List<Row> rows = large.rows().collect();
```

`query` lit la requête et la traduit sur le membre appelant. Le résultat a trois parties :

- `schema()` donne le nom et le [type](#types-et-valeurs) de chaque colonne, dans l’ordre du `SELECT`. Il ne lance aucun
  job et reste connu quand le résultat n’a aucune ligne.
- `plan()` donne les [étapes de la requête](#plan-dune-requête), avec les noms de ses tables et de ses colonnes, sans lancer
  de job.
- `rows()` est un `Dataset<Row>` ordinaire. Une action (`collect`, `count`, `write`…) lance son calcul.

`rows().explain()` montre les tâches du cluster : les colonnes lues dans les fichiers Parquet, ce
que chaque source filtre elle-même et le nombre de clés lues quand une map ne l’est pas en entier.

Pour n’afficher que les premières lignes, donnez leur nombre : `large.rows(50).take(50)`. Chaque tâche s’arrête alors après
50 lignes, et ces 50 premières lignes sont celles de `rows()`. Une requête qui agrège, ou dont un calcul peut échouer comme
une division, calcule toutes ses lignes : aucune erreur n’est masquée.

Un catalogue `LegioSql` est immuable, donc partageable entre threads.

Pour comparer une colonne à une valeur dans `WHERE`, passez les paramètres positionnels séparément.
`sql.parameterTypes(texte)` indique le type attendu dans l’ordre des marqueurs. Le planificateur lie
les valeurs dans l’arbre SQL, sans les insérer dans le texte.

```java
SqlDataset rowsInCity = sql.query("SELECT id FROM orders WHERE city = ?", List.of("Lyon"));
```

Le schéma sert à déclarer une table qui contient ce résultat, sans recopier ses colonnes :

```java
SqlDataset totals = sql.query("SELECT city, SUM(amount) AS total FROM sales GROUP BY city");
totals.rows().keyBy(row -> row.get("city")).saveToMap("totals");
LegioSql withTotals = sql.withMap("totals", totals.schema(), "totals");
```

Une ligne qui n’a pas de clé (ici, une ville `NULL`) fait échouer l’écriture dans une map : écartez-la dans la requête.

Pour garder un résultat en Parquet, écrivez ses lignes, avec les colonnes de la requête :

```java
sql.query("SELECT city, SUM(price) AS total FROM sales GROUP BY city")      // price DECIMAL(12, 2)
        .rows()
        .write(ParquetSink.to("legio:/data/totals", ParquetSchema.of(
                ParquetSchema.optional("city", ParquetType.STRING),
                ParquetSchema.optionalDecimal("total", 38, 2))));
```

## SQL accepté

Une requête `SELECT … FROM une_table [JOIN …] [WHERE …] [GROUP BY …] [HAVING …]`. Toute autre syntaxe lève
une `SqlRefusedException` dans `query`, avant de lancer la moindre tâche. `line()` et `column()` donnent l’endroit de la
requête, quand il est connu.

| Élément | Accepté |
|---|---|
| Colonnes | `*`, `t.*`, expressions, alias, alias de table. Les noms ne tiennent pas compte de la casse. |
| Jointures | `[INNER] JOIN`, `LEFT JOIN`, `RIGHT JOIN`, `FULL JOIN`, avec `ON` et au moins une égalité. Plusieurs tables, ou la même deux fois avec des alias. |
| Comparaisons | `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN (liste)`, `IS [NOT] DISTINCT FROM` |
| Logique | `AND`, `OR`, `NOT`, `IS [NOT] NULL`, `IS [NOT] TRUE`, `IS [NOT] FALSE` |
| Agrégats | `COUNT(*)`, `COUNT(x)`, `SUM(x)`, `AVG(x)`, `MIN(x)`, `MAX(x)`, avec ou sans `GROUP BY`, et dans `HAVING` |
| Calcul | `+`, `-`, `*`, `/`, signe, `CASE`, `COALESCE`, `NULLIF`, `CAST` vers un type plus large |
| Littéraux | nombres, texte, booléens, `DATE '2026-12-24'` |

**Refusé :** jointures sans égalité (`CROSS JOIN`, virgule), `USING` et `NATURAL`, sous-requêtes, `DISTINCT` (dans un
agrégat aussi), `FILTER`, `ROLLUP`, `CUBE` et `GROUPING SETS`, les autres agrégats, `ORDER BY`, `LIMIT`, `UNION`,
`WITH`, fonctions de fenêtre, modulo, `LIKE`, `||` et les autres fonctions, conversion d’un texte, conversion qui réduit la
précision, heures et horodatages, écritures et DDL. Un paramètre `?` est refusé si la requête arrive sans ses valeurs :
donnez-les avec `query(texte, paramètres)`. Une requête dépasse la limite au-delà de 100 000 caractères ou de 64 niveaux d’expressions
imbriquées.

Un mot réservé du SQL (`day`, `value`, `next`, `measure`…) s’écrit entre guillemets doubles : `SELECT "day" FROM t`.
`GROUP BY` prend des colonnes, des expressions, la position d’une colonne du résultat (`GROUP BY 1`) ou son alias, avec
les règles de PostgreSQL. Si une colonne de la table porte le même nom que l’alias, la colonne l’emporte. Un alias n’est
reconnu que seul, pas dans une expression, et jamais dans `HAVING`. Une position est refusée à côté de `*`.

Deux colonnes du résultat ne peuvent pas porter le même nom, casse ignorée : nommez les colonnes au lieu de `*` quand
deux tables jointes en partagent un. Une expression sans alias s’appelle
`EXPR$0`, `EXPR$1`… Un nom vide est refusé.

## Types et valeurs

| `SqlType` | Valeur dans les résultats | Valeurs acceptées dans les lignes |
|---|---|---|
| `BOOLEAN` | `Boolean` | `Boolean` |
| `INTEGER`, `BIGINT` | `Integer`, `Long` | tout nombre exact et entier qui tient dans le type |
| `DOUBLE` | `Double` | `Double`, `Float` |
| `decimal(p, s)`, 38 chiffres au plus | `BigDecimal` | tout nombre exact qui tient dans le type sans arrondi |
| `VARCHAR` | `String` | `String` |
| `DATE` | `LocalDate` | `LocalDate` |

Toutes les colonnes acceptent `NULL`. Les règles suivantes évitent un résultat faux :

- **Logique à trois valeurs.** Une comparaison avec `NULL` est inconnue, et `WHERE` ne garde que les lignes où la
  condition est vraie. Les tests comparent chaque opérateur à DuckDB sur les mêmes lignes.
- **Nombres.** Les entiers et les décimaux se comparent et se calculent exactement. Dès qu’un `DOUBLE` intervient,
  l’opération se fait en `DOUBLE`. `NaN` est égal à lui-même et plus grand que tout autre nombre, comme dans
  PostgreSQL et DuckDB. `0.0` et `-0.0` sont égaux.
- **Dépassement.** Un entier ou un décimal qui déborde fait échouer le job. Un type décimal de plus de 38 chiffres est
  refusé avant l’exécution.
- **Division.** Entre entiers, elle tronque vers zéro comme dans PostgreSQL : `7 / 2` donne 3 et `-7 / 2` donne -3. Dès
  qu’un `DECIMAL` intervient, le quotient est un [décimal arrondi](#division-des-décimaux). Une division par zéro fait
  échouer le job, en `DOUBLE` aussi.
- **`REAL`.** La valeur est élargie en `DOUBLE`. `0.1` en `REAL` diffère donc du littéral `0.1`.
- **Texte.** Comparaison par point de code Unicode, sans collation, quelle que soit celle de la base lue.
- **Types différents.** Comparer un texte et un nombre est refusé.
- **Schéma faux.** Une ligne lue qui contredit le schéma fait échouer le job, avec le nom de la colonne et sans la
  valeur. Une ligne que la base ou le fichier a déjà écartée, ou que la [lecture par clé](#lecture-dune-map-par-clé) d’une
  map laisse de côté, n’est pas contrôlée : le schéma doit décrire les types réels.

### Jointures

```sql
SELECT c.name, COUNT(o.id) AS orders, SUM(o.amount) AS total
FROM clients c LEFT JOIN orders o ON o.client = c.id AND o.amount > 0
GROUP BY c.name
```

- **Égalité obligatoire.** Le `ON` contient au moins une égalité entre une valeur de chaque table, reliée au reste par
  `AND`. Il en accepte plusieurs, et des expressions comme `a.x + 1 = b.y`.
- **Clés.** Une clé `NULL` ne correspond à rien. `1`, `1.0` et `1.00` correspondent entre eux, quel que soit le type
  numérique. Un `DOUBLE` se compare en `DOUBLE`, comme dans un `WHERE`. Des clés en double donnent toutes les paires.
- **`ON` et `WHERE`.** Une jointure externe garde les lignes sans correspondance : une autre condition du `ON` décide
  de ce qui correspond, jamais de ce qui est gardé. Celles du `WHERE` s’appliquent aux lignes obtenues.
- **Filtrer tôt.** Une condition sur une seule table la filtre avant la jointure, et peut atteindre sa source, quand le
  résultat reste le même. C’est le cas pour un `JOIN`, sauf si la condition peut échouer, comme une division. Le `WHERE`
  d’un `LEFT JOIN` filtre aussi la table de droite s’il écarte les lignes sans correspondance : `o.amount > 0` le fait,
  `o.id IS NULL` non.

**Petite table copiée.** Une petite table est copiée sur chaque membre, et l’autre est lue là où elle est, sans être
redistribuée. Le choix est automatique, avec un résultat identique :

- **Quand.** La table vient de fichiers Parquet et ne doit pas dépasser 16 Mio. L’estimation part du nombre de lignes des
  fichiers et du type des colonnes utiles. Un texte y compte pour 40 octets, et une condition pour rien. Si les deux tables
  tiennent, la plus petite est copiée.
- **Jamais copiées.** Une map, une base JDBC, une source maison ou le résultat d’une autre jointure, faute d’en
  connaître la taille à l’avance. Une table dont toutes les lignes sont gardées non plus : celle de gauche d’un
  `LEFT JOIN`, les deux d’un `FULL JOIN`. Une jointure externe dont le `ON` compare les deux tables autrement que par
  égalité redistribue toujours.
- **Estimation fausse.** La taille exacte est vérifiée avant la copie. Au-delà de la limite, la requête recommence en
  redistribuant les deux tables. Elle réussit, mais la petite table a été lue pour rien. Le membre qui a lancé la requête
  doit encore être là. Voir les [limites](#limites).
- **Voir le choix.** `strategy()` de l’étape `Join` du [plan](#plan-dune-requête). `rows().explain()` affiche de son côté
  `broadcast join` ou `join of shuffles`.
- **Régler.** `sql.withBroadcastLimit(64L << 20)` change la limite, `sql.withBroadcastLimit(0)` désactive la copie. Chaque
  membre garde sur son tas une copie par jointure et par requête en cours.

Sinon, les deux tables sont redistribuées par clé, y compris deux maps de même clé. Seules les colonnes utiles voyagent
dans les deux cas.

**Mémoire d’une redistribution.** Pour chaque clé, un membre garde en mémoire toutes les lignes de la table de gauche (de droite pour un
`RIGHT JOIN`) qui la portent. Une clé très fréquente peut donc remplir le tas : pour un `JOIN`, écrivez à droite la table
où elle est la plus fréquente. Une jointure externe dont le `ON` compare les deux tables autrement que par égalité garde
les lignes des deux tables pour chaque clé, et redistribue les lignes deux fois.

### Division des décimaux

Un quotient avec au moins un `DECIMAL` et sans `DOUBLE` est un `DECIMAL(38, e)`, arrondi au plus proche, la moitié
s’éloignant de zéro. `e` vaut 16, ou l’échelle du plus précis des deux nombres si elle est plus grande et que la partie
entière garde sa place : `1 / 3.0` donne `0.3333333333333333`. Un quotient dont la partie entière ne tient pas fait
échouer le job, au-delà de 22 chiffres quand `e` vaut 16.

PostgreSQL arrondit de la même façon mais choisit l’échelle pour chaque valeur, afin de garder au moins 16 chiffres
significatifs. Ici, l’échelle dépend seulement des types, d’où trois différences :

- `1 / 3.0` a 16 décimales au lieu de 20, et `100000 / 3.0` en a 16 au lieu de 12.
- Un très petit quotient garde moins de chiffres significatifs, et donne 0 au-dessous de 0,00000000000000005.
- Un très grand quotient échoue, alors que PostgreSQL le calcule.

Dans les deux derniers cas, `CAST(a AS DOUBLE) / b` garde environ 16 chiffres significatifs.

### Agrégats

| Agrégat | `INTEGER` | `BIGINT` | `DECIMAL(p, s)` | `DOUBLE` |
|---|---|---|---|---|
| `COUNT` | `BIGINT` | `BIGINT` | `BIGINT` | `BIGINT` |
| `SUM` | `BIGINT` | `DECIMAL(38, 0)` | `DECIMAL(38, s)` | `DOUBLE` |
| `AVG` | `DECIMAL(38, 16)` | `DECIMAL(38, 16)` | `DECIMAL(38, e)` | `DOUBLE` |
| `MIN`, `MAX` | type de l’argument | type de l’argument | type de l’argument | type de l’argument |

`e` vaut `s`, et au moins 16. Il diminue si la partie entière a besoin de la place, sans descendre sous `s`. `COUNT`,
`MIN` et `MAX` acceptent aussi les textes, les dates et les booléens.

- **`NULL`.** Les agrégats ignorent les `NULL`, sauf `COUNT(*)`. Sans aucune valeur, `COUNT` donne 0 et les autres
  `NULL`. Les `NULL` d’une clé de `GROUP BY` forment un seul groupe.
- **Sans `GROUP BY`.** Le résultat a toujours une ligne, même sur une table vide.
- **Clés égales.** `1.0` et `1.00`, `0.0` et `-0.0`, et tous les `NaN` forment chacun un seul groupe.
- **Exactitude.** La somme de nombres exacts est exacte, et la moyenne est arrondie une fois, au plus proche, la moitié
  s’éloignant de zéro. Une somme qui ne tient pas dans son type fait échouer le job, même en `DOUBLE`. Les sommes de
  `DOUBLE` dépendent de l’ordre des additions dans leurs derniers chiffres.

Chaque membre agrège ses lignes avant de les envoyer : le réseau transporte un état par groupe et par partition.

## Sources

- **Parquet, schéma lu dans les fichiers.** `withTable(nom, source)` lit une fois le pied de chaque fichier et en tire les
  colonnes. Il échoue aussitôt s’il n’y a aucun fichier, si l’un d’eux est illisible, ou si les fichiers n’ont pas les mêmes
  colonnes et les mêmes types. Il refuse aussi une colonne sans [type SQL](#types-et-valeurs) (heure, horodatage, entier non
  signé, binaire, liste, map, structure, décimal de plus de 38 chiffres) et deux noms qui ne diffèrent que par la casse. Le
  message nomme les colonnes ; choisissez les autres avec `ParquetSource.columns` :

    ```java
    sql.withTable("events", ParquetSource.of("legio:/data/events").columns("id", "city"))
    ```

    Seules les colonnes choisies forment alors le schéma, dans cet ordre. Il ne change plus ensuite : une colonne ajoutée aux
    fichiers est ignorée tant que la table n’est pas déclarée à nouveau.

- **Parquet, schéma déclaré.** `withTable(nom, schéma, source)` évite cette lecture et ignore les colonnes non déclarées.
  Un décimal peut être déclaré avec plus de chiffres que le fichier, jamais avec moins, avant ou après la virgule.
- **Parquet, à chaque requête.** `query` lit d’abord le pied de chaque fichier et refuse une colonne déclarée absente ou d’un autre
  type. Le [lecteur Parquet](../legio-dataset-parquet/README.fr.md) rend une heure, un horodatage, un UUID ou un entier non signé
  sous sa forme brute, et ne lit pas les listes, maps et structures : ces colonnes sont refusées. Seules les colonnes utiles à la
  requête sont lues, même si le `ParquetSource` en demande d’autres. `COUNT(*)` lit la plus petite. La requête lit les fichiers
  vérifiés : un fichier ajouté ensuite est ignoré. Ce contrôle ne s’applique pas à une source maison qui enveloppe un
  `ParquetSource`.
- **JDBC.** `JdbcSource` accepte les décimaux et les dates. La base n’envoie que les colonnes utiles à la requête et reçoit
  une partie de la condition en paramètres. `query` ne se connecte pas à la base : une colonne déclarée d’un autre type que
  le sien ne fait échouer la requête que si une de ses valeurs est lue. Déclarez ses vrais types.
- **Map.** `withMap` lit les valeurs `Row` d’une map distribuée. La clé n’est pas une colonne : recopiez-la dans la
  ligne si la requête en a besoin, et [dites quelle colonne la contient](#lecture-dune-map-par-clé).
- **Map de valeurs simples.** `withMapEntries` donne une ligne par entrée : une colonne pour la clé, une pour la valeur.
- **Map, colonnes déclarées pour tout le cluster.** `SqlMaps.of(legio).declare("clients", schéma)` partage les colonnes d’une map
  avec tous les membres. [SQL Studio](../legio-console/README.fr.md#sql-studio) la propose alors comme une table, et
  `SqlMaps.of(legio).schema("clients")` rend le schéma à donner à `withMap`. Par défaut, renouvelez la déclaration à chaque démarrage.
  Le [catalogue persistant](../legio-server/README.fr.md#tables-gérées-et-écritures) permet de retrouver les définitions sur disque. Elle ne contrôle pas les lignes : une
  requête échoue sur une ligne qui n’y correspond pas.
- **CSV et sources maison.** Toute `DataSource<Row, ?>` convient si ses lignes ont les types déclarés.

### Charger un fichier Parquet ou l’interroger directement

Plusieurs nœuds peuvent lire un même fichier. Avec `byRowGroup()`, chaque groupe de lignes est lu par une tâche. Sans cette
option, ou si le fichier n’a qu’un groupe, un seul nœud le lit en entier. Le résultat se charge ensuite dans une map :

```java
LegioSql file = LegioSql.on(Datasets.on(node))
        .withTable("fichier", ParquetSource.of("legio:/data/ventes.parquet").byRowGroup());
SqlDataset sales = file.query("SELECT id, ville, montant FROM fichier");
sales.rows().keyBy(row -> row.get("id")).saveToMap("ventes");       // lignes réparties entre les nœuds

SqlDataset summary = LegioSql.on(Datasets.on(node))
        .withMap("ventes", sales.schema(), "ventes")                // colonnes trouvées dans le fichier
        .query("""
                SELECT ville, COUNT(*) AS nb, SUM(montant) AS total, AVG(montant) AS moyenne
                FROM ventes
                GROUP BY ville
                """);
```

- **Charger** si plusieurs requêtes portent sur les mêmes données. Elles sont alors en mémoire, et chaque nœud agrège celles
  qu’il détient. La clé doit être unique : deux lignes de même clé n’en laissent qu’une.
- **Interroger le fichier** pour une seule requête, ou si les données ne tiennent pas dans la mémoire du cluster.

La lecture est répartie entre les nœuds, mais une tâche ne tourne pas forcément sur le nœud qui stocke le fichier.
La démo [`sql-parquet`](../docs/examples/demos.fr.md#synthèse-sql-dun-fichier-parquet) montre les deux façons sur trois nœuds :
`./gradlew demo -Pdemo=sql-parquet`.

### Filtres appliqués par la source

La condition est toujours réévaluée sur les lignes lues. La source en reçoit seulement ce qu’elle ne peut pas fausser,
entre une colonne et un littéral du même genre :

| Condition | Parquet | JDBC | Source maison |
|---|---|---|---|
| Nombre : `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `[NOT] IN` | oui | oui | oui |
| Texte : `=`, `IN` | oui | oui | oui |
| Texte : `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `NOT IN` | oui | non, l’ordre dépend de la collation | non |
| Date | oui | oui | non |
| `IS NULL`, `IS NOT NULL` | oui | oui | oui, sauf `IS NULL` sur une date |
| Booléen, calcul, comparaison de deux colonnes, `IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE` | non | non | non |

`AND` transmet les parties possibles, `OR` seulement si toutes le sont. `NOT` suit les mêmes règles.

Un fichier Parquet saute alors les groupes de lignes que leurs statistiques excluent. Les décimaux stockés en octets n’en ont
pas de fiables, et `>`, `>=` ou `<>` sur un `DOUBLE` n’en saute aucun, car un `NaN` peut s’y cacher. L’effet
dépend du tri des fichiers : une condition sur une colonne sans ordre lit tous les groupes.

`JdbcSource` peut transmettre à la base une condition [plus large](../legio-dataset-jdbc/README.fr.md) que celle reçue.

### Lecture d’une map par clé

Une requête parcourt toute la map et teste la condition sur chaque ligne. Elle ne lit que les entrées demandées quand la
condition donne leur clé :

```java
LegioSql orders = LegioSql.on(Datasets.on(node))
        .withMap("orders", orderSchema, "orders", "id");            // id contient la clé de la map
orders.query("SELECT city FROM orders WHERE id IN (?, ?)", List.of(12L, 40L));
```

- **Conditions.** `clé = valeur`, `clé IN (…)`, ou plusieurs reliées par `OR`, seules ou avec d’autres conditions par `AND`.
  La condition choisie est dans `pushed` de l’étape `Read` du [plan](#plan-dune-requête). Toutes restent testées sur les
  lignes lues.
- **La colonne contient la clé exacte**, dans la classe Java du [type](#types-et-valeurs) : `Long` pour un `BIGINT`,
  `Integer` pour un `INTEGER`, un `BigDecimal` à l’échelle de la colonne pour un `DECIMAL`. Rien ne le contrôle : une ligne
  rangée sous une autre clé manque au résultat.
- **Tables gérées.** La clé primaire est reconnue par le [service JDBC](../legio-jdbc-server/README.md) et par SQL Studio,
  sans rien déclarer.
- **`withMapEntries`.** La clé est connue si sa colonne est un texte, une date ou un `DOUBLE`. Un nombre exact a plusieurs
  formes possibles comme clé (`5`, `5L`, `5.00`) : la map est alors parcourue.
- **Sinon, toute la map est lue** : plage de clés, clé `BOOLEAN`, clé comparée à un `DOUBLE` quand elle ne l’est pas,
  condition qui contient un calcul capable d’échouer. Les index d’une map ne servent pas au SQL : ils ne portent pas sur les
  colonnes d’un `Row`.

## Dépendances et membres

Calcite ajoute 45 jars et 29,2 Mo au membre qui appelle `query`. `legio-core` garde zéro dépendance. Les tâches
utilisent uniquement `legio-sql` et la source. Un membre qui exécute sans planifier peut donc exclure
`org.apache.calcite` de ses dépendances :

```kotlin
implementation("io.fginc.legio:legio-sql:VERSION") { exclude(group = "org.apache.calcite") }
```

Sur le chemin de modules, ajoutez `--add-modules com.fasterxml.jackson.databind` : Calcite n’est pas un module JPMS et
ne déclare pas cette dépendance. Un membre sans Calcite doit utiliser le chemin de classes.

## Plan d’une requête

`plan()` donne la liste des étapes, des tables vers le résultat. Ce sont celles que `rows()` exécutera : elles sont notées
au moment où chaque opération est choisie.

```java
for (SqlStep step : sql.query("""
        SELECT city, COUNT(*) AS nb, SUM(amount) AS total
        FROM sales
        WHERE amount > 5 AND id + 1 > 3
        GROUP BY city
        HAVING SUM(amount) >= 10
        """).plan()) {
    switch (step) {
        case SqlStep.Read read -> …        // sales ; colonnes id, city, amount ; amount > 5 à la source, id + 1 > 3 ensuite
        case SqlStep.Group group -> …      // clé city ; COUNT(*), SUM(amount)
        case SqlStep.GroupFilter having -> … // SUM(amount) >= 10
        case SqlStep.Result result -> …    // city, nb = COUNT(*), total = SUM(amount)
        case SqlStep.Join join -> …
        case SqlStep.Filter filter -> …
    }
}
```

| Étape | Contenu |
|---|---|
| `Read` | La table, son nom dans la requête, les colonnes lues, les conditions transmises à la source (`pushed`) et celles que seul le cluster teste (`remaining`) |
| `Join` | Le type, les tables de chaque côté, les égalités, les autres conditions du `ON`, et la stratégie : copier la gauche, copier la droite ou redistribuer |
| `Filter` | Les conditions du `WHERE` testées après une jointure. Celles d’une seule table sont en général dans son `Read` |
| `Group` | Les expressions du `GROUP BY` et les agrégats |
| `GroupFilter` | Les conditions du `HAVING` |
| `Result` | Le nom et l’expression de chaque colonne. Toujours la dernière étape |

- **Rien n’est omis.** Ces étapes couvrent tout le SQL pris en charge. Le reste (`ORDER BY`, `LIMIT`, `DISTINCT`, `UNION`,
  sous-requêtes, fenêtres) est refusé par `query`.
- **Expressions.** Un texte proche du SQL, à lire et non à réexécuter. Il montre ce qui est calculé : `BETWEEN` devient deux
  comparaisons, `NULLIF` un `CASE`, et une conversion implicite un `CAST`. Avec plusieurs tables, une colonne porte le nom de
  la sienne : `s.shop`.
- **Condition dans les deux listes.** Une source peut ne recevoir qu’une forme plus large de la condition. Cette forme est
  dans `pushed`, la condition entière dans `remaining`.
- **Numéro d’étape.** `stage()` est le numéro de `Stage` dans `rows().explain()`. Il est absent, faute de certitude, avec une
  jointure ou un agrégat sans `GROUP BY`.
- **Stratégie d’une jointure.** C’est le choix fait avant l’exécution. Une copie qui se révèle trop grande est remplacée par
  une redistribution, sans que le plan le montre.

## Limites

- Les tables sont jointes dans l’ordre écrit. Le seul choix de plan est la [copie d’une petite table](#jointures).
- Une petite table qui dépasse sa limite fait échouer la requête, au lieu de la relancer, dans deux cas rares : le membre
  qui l’a lancée est tombé pendant une écriture, ou un puits a déjà reçu des lignes quand la table, relue après la perte
  d’un membre, a grossi.
- Une source maison rend toutes les colonnes de la ligne.
- Une base JDBC envoie toutes les lignes qui passent la condition : elle ne calcule ni agrégat, ni jointure, ni
  `COUNT(*)`. Pour les lui confier, utilisez `JdbcSource.query(...)`.
- Un groupe de lignes Parquet est lu en entier dès qu’une de ses lignes peut convenir : les index de pages ne sont pas
  utilisés.
- Le pied de chaque fichier Parquet est relu à chaque requête.
- Une map est lue partition par partition pendant que les écritures continuent, sans instantané global. Jointe à
  elle-même, elle est lue deux fois.
- Le [pilote JDBC](../legio-jdbc/README.fr.md) lit les maps déclarées dans `SqlMaps` et autorisées par le
  [service JDBC](../legio-jdbc-server/README.fr.md). HTTP, la CLI et Python ne donnent pas accès au SQL.

Calcite planifie et Dataset exécute : l’[architecture](../docs/ARCHITECTURE.fr.md#sql) décrit cette séparation.
