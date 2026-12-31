# Lire les maps de Legio depuis DBeaver et Java

Avec [legio-server](../legio-server/README.md#jdbc), activez directement le service avec `--jdbc --jdbc-tables=orders`.

Le pilote `io.fginc.legio:legio-jdbc` (Java 17 ou plus récent) interroge un
[membre équipé de legio-jdbc-server](../legio-jdbc-server/README.md) par Apache Avatica 1.28 et Protobuf.
Le pilote fonctionne sur le classpath sans membre Legio, Calcite SQL ni moteur Dataset côté client.
Ces modules sont en développement pour la 0.11.0.

## Essayer avec DBeaver

Depuis la racine du dépôt avec un JDK 25, lancez la démonstration.

```sh
./gradlew :legio-jdbc:driver :legio-jdbc-server:demo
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

## Périmètre

- Une seule instruction `SELECT` du [dialecte Legio SQL](../legio-sql/README.md) par appel.
  Pas d’écriture, de transaction, de lot ni de création de table. Les maps Java ne déclarent pas de clé primaire SQL.
- Les marqueurs `?` comparent directement une colonne dans `WHERE` avec `=`, `<>`, `<`, `<=`, `>`, `>=`
  ou `IS [NOT] DISTINCT FROM`. Le pilote expose les types dans `getParameterMetaData()`.
  Utilisez les méthodes JDBC correspondant à INTEGER, BIGINT, VARCHAR, BOOLEAN, DOUBLE, DECIMAL ou DATE.
  Les valeurs sont liées dans l’arbre SQL et le plan est recalculé à chaque exécution.
- `Statement.setMaxRows` peut raccourcir un résultat. Avatica 1.28 ne transmet pas cette limite
  pour un `PreparedStatement` déjà préparé. Le plafond du serveur s’applique aux deux.
- Fermez le statement et la connexion après usage. En cas de perte du service, ouvrez une nouvelle
  connexion et relancez explicitement la lecture. Un curseur ne migre pas et les données ont pu évoluer.
