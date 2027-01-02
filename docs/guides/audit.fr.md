[Guide de Legio](../README.fr.md) / Exploitation · [English](audit.md)

<!-- À garder synchronisé avec audit.md. -->

# Retrouver une intervention

Chaque serveur conserve les 256 dernières demandes de modification du cluster dans sa
JVM. Un redémarrage vide cette liste. Chaque entrée est aussi envoyée au journal
`io.fginc.legio.server.AdminAudit` au niveau INFO. Collectez la sortie du serveur pour
retrouver une intervention après un arrêt. La rétention de cette copie dépend de
votre outil de journalisation.

Pour consulter le serveur cible depuis un poste autorisé, utilisez son URL HTTPS
et son jeton opérateur. Cet exemple lit le jeton depuis un fichier.

```bash
printf 'Authorization: Bearer %s\n' "$(cat "$LEGIO_TOKEN_FILE")" |
  curl -fsS -H @- "$LEGIO_SERVER/cluster/audit" |
  jq '.[] | select(.action == "maintenance.restart")'
```

Le tableau JSON va du plus ancien au plus récent, par ordre de fin des requêtes.
Chaque ligne indique l’heure de début UTC, l’UUID du serveur, sa génération,
l’adresse du pair TCP, l’identité HTTP disponible, l’action, le résultat et le statut HTTP.
Une réponse 2xx signifie que le serveur a accepté la commande. Après un redémarrage,
vérifiez la nouvelle génération et l’état du nœud. Les réponses 4xx sont des refus.
Le statut -1 indique qu’aucune réponse HTTP n’a été observée.

Par JDBC, le statut vaut 500 pour toute instruction en échec. Lisez `result`, qui vaut `accepted`,
`refused` ou `error`. Le champ `target` donne la table, sauf si la demande refusée vise une table
que le cluster ne déclare pas.

- `local-owner` identifie une commande locale authentifiée avec le secret privé
  de la JVM. `trusted:<id>` identifie le profil de maintenance vérifié par l’autorité.
- `operator` représente le jeton commun. Avec la console web, l’adresse est celle de
  la console. Derrière un proxy, elle peut être celle du proxy. Pour attribuer une
  action à une personne, rapprochez l’événement des logs d’accès individuels.
- Un client authentifié par un jeton de map apparaît sous son nom si son action est
  refusée. `unauthenticated` désigne une authentification absente ou invalide,
  `anonymous` un serveur sans authentification. La lecture du journal nécessite
  toujours un jeton opérateur.
- Les changements d’état, les modifications d’attributs, la relecture des certificats TLS, la maintenance, la sauvegarde,
  la restauration, l’acceptation d’une perte et, par JDBC, `table.create`, `table.alter` et `table.drop`
  sont tracés. Les lectures, les opérations
  métier, les appels Java directs et les échecs de connexion avant HTTP ne le sont pas.
  Les arguments libres et les secrets sont exclus. Protégez les logs qui contiennent
  les adresses et identifiants.
- Une extension peut aussi recevoir les lectures et les écritures, en HTTP comme en JDBC. Voir les
  [actions et leurs limites](../../legio-server/README.fr.md#jdbc-et-extensions).
- La console embarquée écrit ses changements locaux d’état et d’attributs, sauvegardes
  et restaurations dans `LEGIO_CONSOLE_LOG` (par défaut `legio-console.log`), sous
  `io.fginc.legio.console.AdminAudit` avec l’identité `local-console`. Les demandes de
  maintenance reçues par un serveur sont consignées sur ce serveur.

## Suivre les accès aux données et les demandes de calcul

Pour activer la trace sur un membre, démarrez `legio-server` avec `--log-operations` ou
`LEGIO_LOG_OPERATIONS=true`. Par défaut elle est désactivée. Le journal
`io.fginc.legio.server.OperationAudit` écrit au niveau INFO une ligne JSON par opération
de données HTTP ou JDBC et par demande de calcul HTTP couverte par `operationAudit()`,
y compris les refus. Une soumission acceptée ne préjuge pas du résultat du calcul.

La ligne contient l’heure, le membre et sa génération, l’adresse source, l’acteur, l’action
(par exemple `data.map.read`), le résultat et le code HTTP. Elle exclut les jetons, les URL,
le SQL, les noms de tables, les clés, les valeurs et les arguments. Les extensions conservent
leurs propres réglages. L’historique de 256 interventions reste réservé à l’administration.

Protégez les logs et réglez leur conservation dans votre outil de collecte. Le volume et la
latence peuvent augmenter. Le niveau de journalisation peut filtrer ces lignes. Cette trace
locale ne garantit ni l’intégrité ni la conservation des événements.
