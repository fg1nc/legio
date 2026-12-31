# Publier des tables en lecture seule sur un membre Legio

Avec [legio-server](../legio-server/README.md#jdbc), activez directement le service avec `--jdbc --jdbc-tables=orders`.

Ajoutez `io.fginc.legio:legio-jdbc-server` au classpath du membre qui reçoit les requêtes (JDK 25).
Les exécuteurs doivent disposer de [legio-sql](../legio-sql/README.md) et de `legio-dataset`
avec `service(Datasets.SERVICE)`. Aucun port JDBC ne s’ouvre automatiquement.
Le [guide du pilote](../legio-jdbc/README.md) présente la démo et la configuration de DBeaver.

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
membres et doivent être renouvelées après l’arrêt complet du cluster. Fermer le service laisse le membre actif.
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

Un lecteur voit toutes les lignes et colonnes des seules maps autorisées. Le serveur vérifie à nouveau
les déclarations avant chaque page. Retirer une déclaration avec `SqlMaps.remove` rend les lectures suivantes
indisponibles et conserve les données. Les lignes déjà reçues par le client restent lisibles.

## Limites d’exécution

| Ressource | Limite |
| --- | --- |
| Appels HTTP en traitement | 32 par service |
| Requête Protobuf et texte SQL | 1 Mio et 65 536 caractères |
| Sessions, statements et curseurs | 64 sessions par lecteur, 64 statements par session et 16 curseurs actifs par lecteur |
| Inactivité | 15 minutes par session et 60 secondes par curseur, nettoyage toutes les 15 secondes |
| Résultat SQL | 100 000 lignes par défaut, dépassement signalé par une erreur |
| Métadonnées | 20 000 lignes par réponse |
| Page et file de lecture | chacune au plus 128 lignes et environ 1 Mio de valeurs |

Le moteur calcule les partitions avant de parcourir les résultats. Ces limites bornent le transfert
JDBC et la file de lecture sur le membre, sans limiter la mémoire totale du calcul distribué.
Une ligne trop volumineuse échoue. Une erreur peut survenir après la livraison de premières pages.
Fermer le statement interrompt le parcours et demande l’annulation du calcul. Les tâches déjà lancées
peuvent encore se terminer. Le délai d’inactivité ne constitue pas un délai global d’exécution.

## Vérification

```sh
./gradlew :legio-jdbc:build :legio-jdbc-server:build :legio-sql:check
```

Les tests démarrent de vrais membres, interrogent le service avec les deux pilotes et vérifient
la séparation des lecteurs. Le test HTTPS crée un certificat éphémère et lance une JVM cliente isolée.
