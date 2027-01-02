<!-- À garder synchronisé avec README.md. -->

# Publier des tables JDBC sur un membre Legio

[English](README.md)

Avec [legio-server](../legio-server/README.fr.md#jdbc), activez directement le service avec `--jdbc --jdbc-tables=orders`.

Ajoutez `io.fginc.legio:legio-jdbc-server` au classpath du membre qui reçoit les requêtes (JDK 25).
Les exécuteurs doivent disposer de [legio-sql](../legio-sql/README.fr.md) et de `legio-dataset`
avec `service(Datasets.SERVICE)`. Aucun port JDBC ne s’ouvre automatiquement.
Le [guide du pilote](../legio-jdbc/README.fr.md) présente la démo et la configuration de DBeaver.

## Sur le poste local

Sur un membre existant, déclarez les colonnes d’une map dont les valeurs sont des `Row`.
Les noms de maps sont exacts. L’accès exige à la fois une déclaration dans `SqlMaps` et
l’autorisation explicite du service. Une déclaration seule ne crée aucune map.

```java
SqlMaps.of(node).declare("orders", SqlSchema.of(
        new SqlColumn("id", SqlType.INTEGER),
        new SqlColumn("city", SqlType.VARCHAR),
        new SqlColumn("amount", SqlType.BIGINT)));

try (var jdbc = JdbcServer.on(node).localTables("orders").start()) {
    // Conserver le serveur ouvert pendant l'utilisation de jdbc:legio://127.0.0.1:8765
}
```

`JdbcServer` se trouve dans `io.fginc.legio.jdbc.server`. Les déclarations sont partagées entre
membres. Sans persistance du catalogue, renouvelez-les après l’arrêt complet du cluster. Fermer le service laisse le membre actif.
Le membre planifie une seule requête et le moteur Dataset distribue le travail sur les partitions.

## Accès distant

L’écoute hors boucle locale exige TLS et au moins un lecteur nommé. Fournissez le contexte TLS
du serveur et un vérificateur de mot de passe par lecteur. Cet exemple suppose que l’application
dispose d’un `SSLContext` nommé `tls` et d’un service d’identités nommé `accounts`.

```java
var jdbc = JdbcServer.on(node)
        .bind(new InetSocketAddress("10.0.0.12", 8765))
        .tls(tls)
        .reader("reporting", password -> accounts.verify("reporting", password), "orders")
        .maxRows(10_000)
        .start();
```

Le serveur vérifie HTTP Basic à chaque requête, y compris pour les pages suivantes.
Le vérificateur doit accepter des appels concurrents. Ne journalisez ni les mots de passe ni les valeurs SQL.
Les traces détaillées de Calcite peuvent contenir les valeurs liées. Réservez ce service à un réseau
de confiance, protégez le port et appliquez des limites de connexions et de durée au niveau réseau.
Le mode local anonyme est incompatible avec les lecteurs nommés.
Un lecteur nommé exige un mot de passe d’au moins 16 caractères, même en mode embarqué.
Le vérificateur ne reçoit jamais les mots de passe plus courts. Renommez tout lecteur nommé
`operator`, `anonymous`, `unauthenticated` ou `audit` avant la mise à jour. HTTPS exige TLS 1.3.
Les lecteurs et les extensions partagent les [limites de connexion](../docs/reference/security.fr.md#sécurité) du serveur JDBC.

Pour un annuaire, `.signIn(authenticator, droits)` reconnaît d’autres appelants après les lecteurs nommés.
`JdbcRights` répond à chaque requête pour la lecture, l’écriture et la suppression de chaque map. Les lecteurs nommés
deviennent alors facultatifs. `.audit(...)` reçoit un `JdbcOperation` par opération, avant la réponse, refus compris.
Il donne l’appelant, les tables, le résultat et jamais le texte SQL ni les valeurs. L’appelant attend la fin de
l’appel et ne reçoit aucune réponse après une exception. [legio-server](../legio-server/README.fr.md#jdbc-et-extensions)
relie ces deux points à ses extensions.

Un lecteur voit toutes les lignes et colonnes des seules maps autorisées. Le serveur vérifie à nouveau
les déclarations avant chaque page. Retirer une déclaration avec `SqlMaps.remove` rend les lectures suivantes
indisponibles et conserve les données. Les lignes déjà reçues par le client restent lisibles.

## Écritures par clé

Sur [legio-server](../legio-server/README.fr.md#tables-gérées-et-écritures), les écritures exigent une autorisation par nom de map.
Dans une application embarquée, ajoutez `.writableTables("reporting", "customers")` après `.reader(...)` pour
le compte concerné, ou `.writableTables("", "customers")` après `.localTables()` en local.
Le droit inclut la création et la lecture. `.discoverMaps(true)` ne donne aucun droit d’écriture.

- `CREATE TABLE` accepte des identifiants simples sans guillemets. Les colonnes sont normalisées en minuscules.
  La clé primaire simple, indiquée sur la colonne, est de type INTEGER, BIGINT ou VARCHAR.
  Autres types possibles pour les valeurs BOOLEAN, DATE, DOUBLE et DECIMAL(p,s).
  VARCHAR accepte une longueur maximale. `NOT NULL` est vérifié lors des écritures.
- `INSERT` prend une seule ligne et refuse les doublons avec SQLState `23505`.
  `UPDATE` et `DELETE` exigent une égalité sur la clé primaire immuable et renvoient 0 ou 1.
  Les valeurs et la clé acceptent des marqueurs `?`. Utilisez `PreparedStatement` pour les entrées externes.
- L’écriture conditionnelle s’applique à une clé. En cas de conflit, `40001` signale la modification concurrente.
  Après `40003` ou une perte de connexion, relisez la ligne avant de décider de réessayer.
  Les transactions et les expressions de mise à jour sont exclues.
- Utilisez la même version sur tous les membres avant de créer des tables. Les déclarations Java restent
  distinctes. Les tables gérées ne peuvent être remplacées ou retirées avec `SqlMaps.declare` ou `remove`.

## UPSERT et lots JDBC

`UPSERT INTO customers (id, name) VALUES (42, 'Camille')` ajoute ou remplace **la ligne entière**.
Une colonne nullable omise prend la valeur `NULL`, même si la ligne existait. Pour ne modifier que
les colonnes citées, utilisez `UPDATE`. Un UPSERT réussi compte pour une ligne. Une entrée Java
incompatible ou un changement concurrent de la ligne entre la lecture et l’écriture provoque une erreur.

`Statement` et `PreparedStatement` acceptent `addBatch()`, `executeBatch()` et `executeLargeBatch()`
pour `INSERT`, `UPSERT`, `UPDATE` et `DELETE`. Un appel envoie au plus 256 opérations dans une
requête Protobuf de 1 Mio au maximum. Le serveur vérifie la syntaxe, les droits et les paramètres typés
avant la première écriture. Les lectures et les changements de schéma sont refusés dans un lot.

Les opérations s’exécutent dans l’ordre en autocommit. Chaque compteur vaut 0 ou 1.
La première erreur interrompt le lot et les écritures réussies restent acquises. Le pilote Legio
restitue leur préfixe dans `BatchUpdateException.getUpdateCounts()`. Sur une perte de réponse,
aucun compteur ne peut être confirmé. Le pilote signale alors `40003` et ne rejoue rien.
Vérifiez les clés avant toute reprise. Le pilote Avatica générique ne décode pas les compteurs partiels.

## Ajouter une colonne

Sur une table gérée accessible en écriture, exécutez par exemple

```sql
ALTER TABLE customers ADD COLUMN postal_code VARCHAR(12);
```

La commande ajoute une seule colonne nullable à la fin du schéma, dans la limite de 256 colonnes.
Les mots-clés `COLUMN` et `NULL` sont facultatifs. Les clauses `NOT NULL`, `DEFAULT` et
`PRIMARY KEY` sont refusées. Une map déclarée depuis Java ou découverte reste en lecture seule.

Seul le catalogue change. Les anciennes lignes restent intactes dans la map et SQL renvoie
`NULL` pour la nouvelle colonne. La prochaine mise à jour de chaque ligne lui donne sa forme complète.
Rafraîchissez les métadonnées JDBC et préparez à nouveau les instructions qui utilisent cette table.
Pour continuer à insérer les données de l’ancien schéma, indiquez les noms des colonnes dans `INSERT`.

## Vider ou supprimer une table gérée

Ces commandes exigent deux autorisations sur le même nom. Dans une application embarquée,
ajoutez `.destructiveTables("reporting", "customers")` après
`.writableTables("reporting", "customers")`. Par défaut, même un compte avec accès en écriture
ne peut ni vider ni supprimer la table. Une map déclarée depuis Java ou découverte est toujours protégée.

- `TRUNCATE TABLE customers` vide les lignes et conserve les colonnes, leurs contraintes et la clé.
- `DROP TABLE customers` vide les lignes puis retire la définition du catalogue. Recréer la table sous
  le même nom lui donne une nouvelle identité.

Les deux opérations renvoient 0. Préparez à nouveau les instructions concernées, y compris après
`TRUNCATE`. Les autres écritures JDBC sur la table sont exclues pendant l’opération dans un cluster sain.
Suspendez les accès Java directs et réservez la map à la table. Une ligne écrite en Java sous la même
forme qu’une ligne JDBC est indiscernable et sera supprimée aussi. Les données hors de la map, par
exemple dans un stockage externe chargé à la demande, ne sont pas parcourues.

Le serveur vérifie toutes les lignes avant la première suppression, puis les relit et les retire
conditionnellement, clé par clé. Prévoyez deux parcours de la map. La suppression sur plusieurs
partitions n’est pas atomique. Une panne peut laisser une table partiellement vidée. En cas de
coupure ou de SQLState `40003`, vérifiez les lignes restantes et le catalogue avant de réessayer.

## Limites d’exécution

| Ressource | Limite |
| --- | --- |
| Appels HTTP en traitement | 32 par service |
| Requête Protobuf et texte SQL | 1 Mio et 65 536 caractères |
| Sessions, statements et curseurs | 64 sessions par lecteur, 64 statements par session et 16 curseurs actifs par lecteur |
| Inactivité du client | 15 minutes par session et 60 secondes par curseur, nettoyage toutes les 15 secondes |
| Attente des lignes par appel | 15 secondes, puis une page courte ou vide et le pilote redemande la suite |
| Résultat SQL | 100 000 lignes par défaut, dépassement signalé par une erreur |
| Métadonnées | 20 000 lignes par réponse |
| Page et file de lecture | chacune au plus 128 lignes et environ 1 Mio de valeurs |

Un `SELECT` avec `clé = ?` ou `clé IN (…)` sur la clé primaire d’une table gérée ne lit que ces lignes. Les autres
conditions parcourent la table. Chaque partition s’arrête au nombre de lignes demandé par `Statement.setMaxRows`, ou à la
limite du service, si la requête n’agrège pas et qu’aucun de ses calculs ne peut échouer.

Le moteur calcule les partitions avant de parcourir les résultats. Ces limites bornent le transfert
JDBC et la file de lecture sur le membre, sans limiter la mémoire totale du calcul distribué.
Une ligne trop volumineuse échoue. Une erreur peut survenir après la livraison de premières pages.
Fermer le statement interrompt le parcours et demande l’annulation du calcul. Les tâches déjà lancées
peuvent encore se terminer.

Une requête peut calculer aussi longtemps que nécessaire, avant la première ligne comme entre deux pages.
Le délai d’inactivité court seulement quand le client ne demande plus rien. Son curseur, son calcul et sa
place sont alors libérés. Pendant le calcul, le pilote Legio et le pilote Avatica standard redemandent la
suite sans intervention de l’application. Un proxy devant le service doit laisser plus de 15 secondes à une
réponse. Pour borner la durée d’une lecture, utilisez `Statement.setQueryTimeout` avec le
[pilote Legio](../legio-jdbc/README.fr.md#lectures-longues).

## Vérification

```sh
./gradlew :legio-jdbc:build :legio-jdbc-server:build :legio-sql:check
```

Les tests démarrent de vrais membres, interrogent le service avec les deux pilotes et vérifient
la séparation des lecteurs. Le test HTTPS crée un certificat éphémère et lance une JVM cliente isolée.
