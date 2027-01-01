<!-- À garder synchronisé avec README.md. -->

# legio-dataset-jdbc

[English](README.md)

Source et destination JDBC des datasets de Legio (module JPMS `io.fginc.legio.dataset.jdbc`).

Ajoutez ce connecteur et le pilote de la base sur le membre qui soumet le job et
les [exécuteurs Dataset](../legio-dataset/README.fr.md#placer-une-étape) qui accèdent à la base.
Le connecteur annonce `dataset.jdbc@1` quand le service Dataset est actif.
Le moteur vérifie ce contrat. Le chargement du pilote et la connexion à la base
sont vérifiés lors de l’accès JDBC.

Ajoutez [`legio-dataset-client`](../legio-dataset-client/README.fr.md) pour
soumettre depuis un membre sans moteur. Le connecteur seul n’installe pas
`legio-dataset`. Installez ce moteur explicitement sur les exécuteurs.

```java
JdbcConnector db = JdbcConnector.url("jdbc:postgresql://db/ventes", "legio", "DB_PASSWORD");
Dataset<Row> orders = Datasets.on(legio)
        .read(JdbcSource.table(db, "orders").partitionedBy("id", 0, 1_000_000, 16))
        .where(Filter.and(Filter.ge("amount", 100.0), Filter.eq("city", "Lyon")));
orders.write(JdbcSink.into(db, "big_orders"));
```

- **Connexion.** Le `JdbcConnector` voyage avec le job : chaque membre ouvre ses connexions. Préférez
  un mot de passe lu sur le membre (`url(url, user, variable)` lit une variable d'environnement).
- **Lecture.** `table(db, nom)` ou `query(db, sql)` ; `partitionedBy(colonne, min, max, n)` découpe en
  `n` plages (la première prend aussi les `NULL`, les bornes extrêmes sont ouvertes). Les dates SQL arrivent en
  `java.time`, telles qu'elles sont dans la base : `0001-01-01` reste `0001-01-01`. Un ancien pilote qui ne sait pas
  donner un `LocalDate` peut décaler de quelques jours une date d'avant 1901 : le journal du membre le signale.
- **Annulation.** Annuler le job arrête aussi la requête en cours dans la base, puis ferme la connexion.
- **Colonnes.** `JdbcSource.table(db, "orders").columns("id", "amount")` ne demande que ces colonnes à la base, plus
  celles qu’un filtre doit retester. Le nom exact est cherché d’abord, sinon sans tenir compte de la casse.
- **Filtres.** La base reçoit un `WHERE` avec paramètres et des noms entre guillemets. `explain()` montre ce qui est
  poussé. Les lignes sont celles que garde `Filter`, même si la base compare autrement :

    | Comparaison | Ce que reçoit la base |
    |---|---|
    | Entier, décimal | la même |
    | `DOUBLE` | une condition qui garde aussi `NaN` et les deux zéros |
    | Texte `=` | la même, puis le membre écarte les textes que la collation confond |
    | Texte `<>`, `<`, `<=`, `>`, `>=` | rien : l’ordre dépend de la collation |
    | Date | des jours entiers, entre 1583 et 9999 |
    | Booléen | la même |
    | `IS NULL`, `IS NOT NULL` | la même, sauf `IS NULL` sur une date MySQL ou MariaDB |
    | `REAL`, type énuméré de PostgreSQL | rien |
    | Heure, horodatage, valeur d’un autre genre que la colonne | la même, et la base décide seule |

    Dès qu’une colonne ou un filtre est demandé, chaque partition commence par une requête sans ligne
    (`SELECT * … WHERE 1 = 0`) qui donne les types.

- **Écriture.** Une transaction par partition : une ligne marqueur `(write_id, part)` dans la table de
  suivi (`legio_commits` par défaut, créée si besoin) puis les lignes, par lots de 1 000. Une seconde
  tentative de la même partition annule sa transaction en cas de violation de contrainte.
  Elle ne peut conclure au succès qu’après avoir retrouvé le marqueur exact. Si la réponse au
  commit se perd, la reprise avec le même couple `(write_id, part)` ne réinsère aucune ligne.
  Un nouvel appel à `write(sink)` crée un autre identifiant et peut donc ajouter les mêmes lignes.
- **Export relancé.** `orders.write("commandes-2026-03-31", JdbcSink.into(db, "big_orders"))` se relance avec le même
  identifiant après un arrêt : seules les partitions sans marqueur sont insérées. Les lignes apparaissent partition par partition.
  L'export est complet quand `write` rend la main. La table de suivi reçoit une ligne de plus par export, `part` négatif
  et `row_count` à 0, qui permet de refuser le même identifiant avec une autre table ou un autre nombre de partitions.
  Pour ne compter que les partitions, filtrez sur `part >= 0`.
  [Garantie exacte](../docs/reference/datasets.fr.md#relancer-un-export-après-un-arrêt).
- **Limites.** Les marqueurs restent dans la table de suivi (à purger par l'application, une fois que
  l'export ne sera plus relancé). Une valeur
  `null` est liée par `setObject(i, null)`, que certains pilotes refusent.
