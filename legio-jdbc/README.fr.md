<!-- À garder synchronisé avec README.md. -->

# Interroger les maps de Legio par JDBC

[English](README.md)

Avec [legio-server](../legio-server/README.fr.md#jdbc), activez directement le service avec `--jdbc --jdbc-tables=orders`.

Le pilote `io.fginc.legio:legio-jdbc` (Java 17 ou plus récent) interroge un
[membre équipé de legio-jdbc-server](../legio-jdbc-server/README.fr.md) par Apache Avatica 1.28 et Protobuf.
Le pilote fonctionne sur le classpath sans membre Legio, Calcite SQL ni moteur Dataset côté client.
Ces modules sont en développement pour la 0.11.0.

## Construire le pilote

Sur la branche qui contient ce module, utilisez un JDK 25 à la racine du dépôt.
Choisissez la commande selon le format souhaité.

| Commande | Résultat |
| --- | --- |
| `./gradlew :legio-jdbc:driverFatJar` | Un seul fichier `legio-jdbc/build/libs/legio-jdbc-<version>-all.jar` pour un outil SQL |
| `./gradlew :legio-jdbc:driver` | Le pilote et toutes ses dépendances dans `legio-jdbc/build/driver/` |
| `./gradlew :legio-jdbc:driverZip` | Une archive `legio-jdbc/build/distributions/legio-jdbc-<version>-driver.zip` à décompresser |
| `./gradlew :legio-jdbc:publishToMavenLocal` | Le pilote et ses métadonnées dans le dépôt Maven local |

Dans un outil SQL, chargez **uniquement le JAR `-all.jar`** ou **tous les JAR** du dossier
`driver/`. Évitez de mélanger les deux distributions. La tâche `jar` seule produit
le pilote sans ses dépendances. Dans une application Gradle, après publication locale, ajoutez
`mavenLocal()` et `mavenCentral()` aux dépôts, puis `runtimeOnly("io.fginc.legio:legio-jdbc:0.11.0-SNAPSHOT")`
aux dépendances. Utilisez la version de votre branche.

## IntelliJ IDEA avec Database Tools

1. Lancez `./gradlew :legio-jdbc:driverFatJar`. Pour démarrer les deux membres de démonstration, lancez ensuite `./gradlew :legio-jdbc-server:jdbcDemo`.
2. Dans **Data Sources and Drivers → Drivers**, créez un pilote nommé Legio.
3. Dans **Driver Files → + → Custom JARs**, ajoutez uniquement `legio-jdbc/build/libs/legio-jdbc-0.11.0-SNAPSHOT-all.jar`.
4. Sélectionnez la classe `io.fginc.legio.jdbc.LegioDriver`. Créez une source avec ce pilote, **No auth** pour la démo et l’URL `jdbc:legio://127.0.0.1:8765`.
5. Cliquez sur **Test Connection**, puis essayez le SELECT ci-dessous avec le dialecte SQL générique.

Le serveur répond aux sondes `SELECT 'keep alive'` et `SELECT 1` sans accéder aux maps.
Si une ancienne démo renvoie `42000` à la sonde, mettez à jour le serveur et redémarrez-la.

## Essayer avec DBeaver

Depuis la racine du dépôt avec un JDK 25, lancez la démonstration.

```sh
./gradlew :legio-jdbc:driver :legio-jdbc-server:jdbcDemo
```

Deux membres dans la même JVM utilisent les ports locaux 18761 et 18762.
Le deuxième déclare et remplit les maps. Le premier écoute sur le port 8765.
Attendez le message `Ready`. Toute application locale peut lire ces deux maps tant que la démo tourne.

1. Dans **Database → Driver Manager → New**, créez un pilote générique nommé Legio.
2. Dans **Libraries → Add File**, sélectionnez **tous les JAR** de `legio-jdbc/build/driver/`.
3. Saisissez la classe `io.fginc.legio.jdbc.LegioDriver`, le modèle `jdbc:legio://{host}:{port}` et le port 8765.
4. Créez une connexion à `jdbc:legio://127.0.0.1:8765` sans identifiants. Ouvrez **Tables → orders → Columns**.
5. Ouvrez un éditeur SQL sur cette connexion et exécutez la requête avec **Ctrl+Entrée**.

```sql
SELECT "city", COUNT(*) AS orders_count, SUM("amount") AS total
FROM "orders"
GROUP BY "city"
```

| city | orders_count | total |
| --- | ---: | ---: |
| Lyon | 3 | 245 |
| Nantes | 1 | 65 |
| Paris | 2 | 200 |

L’ordre des lignes peut varier. Les guillemets doubles conservent la casse dans l’analyseur de DBeaver.
La table `samples` contient 300 lignes, dont une avec un libellé NULL.
Sur la démo, `UPDATE orders SET amount = 0 WHERE id = -1` doit échouer avec SQLState `42000`.
Arrêtez la démo avec **Ctrl+C**.

## Métadonnées des clés primaires

Le pilote Legio expose la clé simple des tables gérées avec `DatabaseMetaData.getPrimaryKeys`.
Le nom de table est littéral et la recherche ignore la casse. Le résultat conserve les noms
du catalogue. Les caractères `%` et `_` ne sont pas des jokers ici.

```java
try (var keys = connection.getMetaData().getPrimaryKeys(null, null, "customers")) {
    if (keys.next()) {
        System.out.println(keys.getString("COLUMN_NAME"));
    }
}
```

La colonne `KEY_SEQ` vaut 1. La contrainte anonyme laisse `PK_NAME` à NULL. Les maps Java,
les tables absentes et celles hors des droits du lecteur renvoient toutes un résultat vide.
Avatica 1.28 ne transporte pas directement cet appel. Utilisez le pilote et le serveur Legio
à jour pour afficher les clés. Avec un ancien serveur, la liste reste vide.

## Depuis Java

Ajoutez le pilote et ses dépendances au classpath. JDBC découvre le pilote automatiquement.

```java
try (var c = DriverManager.getConnection("jdbc:legio://127.0.0.1:8765");
     var st = c.prepareStatement("SELECT id FROM orders WHERE city = ? AND amount > ?")) {
    st.setString(1, "Lyon");
    st.setLong(2, 100L);
    try (var rows = st.executeQuery()) {
        while (rows.next()) System.out.println(rows.getInt(1)); // 1
    }
}
```

Pour une connexion distante, utilisez `jdbc:legio:https://sql.example.org:8765` et fournissez
`user` et `password` séparément à JDBC. La JVM doit faire confiance au certificat du serveur.
Le pilote refuse les secrets dans l’URL, les redirections, les options Avatica et le HTTP en dehors
de `127.0.0.1`, `localhost` et `[::1]`. Il se connecte directement, sans proxy système.

Pour tester le service local avec le pilote Apache Avatica standard, utilisez
`jdbc:avatica:remote:url=http://127.0.0.1:8765/avatica;serialization=protobuf`.

## Lectures longues

Une lecture n’a pas de durée limite par défaut. Trois moyens l’arrêtent et demandent l’annulation du calcul
sur le cluster.

| Moyen | Erreur reçue par la lecture |
| --- | --- |
| `Statement.setQueryTimeout(secondes)`, pour chaque appel à `execute`, `executeQuery` ou `next` | `SQLTimeoutException`, SQLState `HYT00` |
| `Statement.cancel()` depuis un autre thread | SQLState `57014` |
| `Connection.close()` depuis un autre thread | SQLState `24000`, `07000` ou `08003` selon le moment |

Après un délai dépassé ou une annulation, ouvrez un nouveau statement. La connexion reste utilisable.
Une écriture déjà commencée va à son terme. Le pilote Avatica standard ignore `setQueryTimeout`, et son
`cancel()` n’interrompt pas l’attente des lignes.

## Tables gérées

Avec les [autorisations d’écriture](../legio-server/README.fr.md#tables-gérées-et-écritures), le même pilote accepte
`CREATE TABLE`, `ALTER TABLE … ADD COLUMN`, `INSERT`, `UPSERT`, `UPDATE` et `DELETE` en autocommit.
Pour [vider ou supprimer une table gérée](../legio-jdbc-server/README.fr.md#vider-ou-supprimer-une-table-gérée)
avec `TRUNCATE TABLE` ou `DROP TABLE`, le compte doit aussi disposer du droit de suppression.
Les [lots JDBC](../legio-jdbc-server/README.fr.md#upsert-et-lots-jdbc) regroupent jusqu’à 256 écritures par clé.
`UPSERT` remplace toute la ligne. Une colonne nullable omise reprend la valeur `NULL`.

```java
try (var p = connection.prepareStatement("UPSERT INTO customers (id, name) VALUES (?, ?)")) {
    p.setLong(1, 42L);
    p.setString(2, "Camille");
    p.addBatch();
    p.setLong(1, 43L);
    p.setString(2, "Lou");
    p.addBatch();
    int[] counts = p.executeBatch();
}
```

En cas d’erreur, `BatchUpdateException.getUpdateCounts()` contient les compteurs déjà confirmés.
Si le pilote perd la réponse à une écriture, il signale `40003` et ne rejoue pas la requête.
Vérifiez l’état de la ligne ou du catalogue avant toute nouvelle tentative.
Les maps Java existantes restent en lecture seule.

## Périmètre de la démo en lecture seule

- En dehors des deux sondes, une seule instruction `SELECT` du [dialecte Legio SQL](../legio-sql/README.fr.md) par appel.
  Pas d’écriture, de transaction, de lot ni de création de table. Les maps Java ne déclarent pas de clé primaire SQL.
- Les marqueurs `?` comparent directement une colonne dans `WHERE` avec `=`, `<>`, `<`, `<=`, `>`, `>=`
  ou `IS [NOT] DISTINCT FROM`. Le pilote expose les types dans `getParameterMetaData()`.
  Utilisez les méthodes JDBC correspondant à INTEGER, BIGINT, VARCHAR, BOOLEAN, DOUBLE, DECIMAL ou DATE.
  Les valeurs sont liées dans l’arbre SQL et le plan est recalculé à chaque exécution.
- `Statement.setMaxRows` peut raccourcir un résultat. Avatica 1.28 ne transmet pas cette limite
  pour un `PreparedStatement` déjà préparé. Le plafond du serveur s’applique aux deux.
- Fermez le statement et la connexion après usage. En cas de perte du service, ouvrez une nouvelle
  connexion et relancez explicitement la lecture. Un curseur ne migre pas et les données ont pu évoluer.
