<!-- À garder synchronisé avec README.md. -->

# Legio HTTP v1

[English](README.md)

Une application peut lire et modifier une entrée d’une map de chaînes depuis
n’importe quel membre qui expose `legio-server`. Le client a seulement besoin
d’une bibliothèque HTTP. En Python, utilisez [legio-client](python/README.fr.md)
pour manipuler les entrées sans construire les requêtes. Pour une intégration directe,
consultez le [contrat OpenAPI](openapi.yaml) ou les exemples autonomes en
[Python](example.py), [Go](example.go), [JavaScript](example.mjs), [C#](example.cs),
[Ruby](example.rb) et [Swift](example.swift). Cette page décrit le contrat.

## Essayer

La page [Clients HTTP](../docs/examples/http-clients.fr.md) lance les six exemples et la bibliothèque
Python contre un cluster local, avec ou sans jeton.

## Jetons et droits

Un client envoie son jeton dans `Authorization: Bearer <jeton>`. Côté serveur, `LEGIO_HTTP_TOKEN` désigne le jeton opérateur avec accès
complet. Garder les environnements séparés. Déclarer les comptes limités avec
`LEGIO_HTTP_CLIENTS`. Sans ces deux réglages, le serveur autorise les accès
anonymes, mais depuis sa propre machine seulement, sauf si `LEGIO_HTTP_BIND_ADDRESS`
l’ouvre. Une autorisation `read=cities` suffit pour GET, `rw=cities` couvre les trois méthodes. Le serveur compare le nom décodé aux droits du compte.

## Cohérence par requête

L’en-tête facultatif `X-Legio-Consistency` accepte `ONE`, `QUORUM`, `ALL` ou `AVAILABLE`. Le serveur
renvoie le niveau demandé dans le même en-tête. Vérifiez sa présence avant de vous
fier au seuil avec un serveur ancien. Un niveau inconnu donne HTTP 400. Si le seuil
est inaccessible, HTTP 503 peut suivre une écriture partielle. Voir les
[seuils et garanties](../docs/reference/maps.fr.md#cohérence-par-opération).

## Contrat sur le réseau

`/v1/maps/{name}/entries/{key}` désigne une entrée. Aucun paramètre de
requête. Encoder **chaque segment séparément** en UTF-8 puis en pourcentage.
Un espace donne `%20`, une barre oblique `%2F`, un signe plus `%2B` (un
`+` littéral reste aussi un plus). Le serveur découpe avant de décoder,
une seule fois. La clé littérale `%2F` s’écrit donc `%252F`. Configurer
les éventuels mandataires pour préserver le chemin brut. Les segments vides,
`.`, `..`, les contrôles ISO et les noms de map commençant par `__legio`
sont interdits.

Le serveur compte les octets UTF-8 de la clé décodée, par exemple deux pour `%C3%A9`.
Le plafond inclusif `LEGIO_HTTP_MAX_KEY_BYTES` vaut 389 120 par défaut. Le serveur
HTTP du JDK et les mandataires peuvent refuser plus tôt l’URL encodée avec ses
en-têtes, avant que Legio puisse renvoyer une erreur JSON.

```sh
entry="$LEGIO_URL/v1/maps/cities/entries/Paris%20%2B%20Lyon"
auth="Authorization: Bearer $LEGIO_HTTP_TOKEN"
curl -i -H "$auth" -H 'Content-Type: text/plain; charset=utf-8' -X PUT --data-binary 'France' "$entry"
curl -i -H "$auth" "$entry"
curl -i -H "$auth" -X DELETE "$entry"
```

| Méthode | Corps de requête | Succès |
| --- | --- | --- |
| PUT | Chaîne UTF-8 brute, de 0 à 1 048 576 octets | 201 sans corps à la création, 200 avec la valeur précédente au remplacement |
| GET | Aucun | 200 avec la valeur exacte, même vide |
| DELETE | Aucun | 200 avec la valeur supprimée |

Le type des chaînes est `text/plain; charset=utf-8`. PUT interprète toujours
le corps en UTF-8. Aucune conversion JSON, aucun saut de ligne ajouté ou
retiré. Une chaîne vide donne HTTP 200 avec zéro octet. PUT et DELETE
renvoient la valeur précédente de la mutation atomique. Un type incompatible
donne 409 et laisse l’entrée intacte.

Sur PUT, l’en-tête facultatif `X-Legio-Ttl-Millis` indique une durée en
millisecondes. Zéro désactive l’expiration. Sans cet en-tête, la durée de
la map s’applique. Mettez à jour le serveur et les clients ensemble.

## Erreurs et compatibilité

Traiter d’abord le statut HTTP. Les erreurs applicatives contiennent un
objet JSON tel que `{"error":"not_found"}`. Une erreur de transport HTTP
ou une URI mal formée peut produire une réponse sans JSON.

| Statut | Champ `error` | Interprétation |
| --- | --- | --- |
| 400 | `invalid_request` | Segment interdit, paramètre ou UTF-8 invalide |
| 401 | Aucun | Jeton absent ou invalide |
| 403 | `Forbidden` | Droit insuffisant sur la map |
| 404 | `not_found` | Clé absente lors d’un GET ou DELETE |
| 404 | `unknown_resource` | Chemin inconnu sous `/v1/` |
| 405 | `method_not_allowed` | Consulter l’en-tête `Allow` |
| 409 | `not_a_string` | GET, PUT ou DELETE sur une valeur d’un autre type, ou d’une classe inconnue du serveur |
| 413 | `value_too_large` | Limite de PUT dépassée |
| 414 | `key_too_large` | Clé décodée trop longue, entrée inchangée |
| 500 | `internal_error` | Échec inattendu du serveur, résultat d’une mutation inconnu |
| 503 | `unknown_outcome` | Mutation peut-être appliquée, ne pas rejouer automatiquement |
| 503 | `unavailable` | Opération refusée, rien n’a été écrit : elle peut être refaite |

Après une coupure, un délai dépassé, un 500 ou un 503 `unknown_outcome`, une
écriture peut déjà avoir pris effet. Relire la clé avant de décider de réémettre une mutation,
surtout si plusieurs clients écrivent. La v1 conserve les garanties de la
map distribuée et ne fournit aucun identifiant de déduplication.

Les ajouts compatibles restent sous `/v1/`. Ignorer les en-têtes et champs
JSON inconnus et traiter un statut inconnu comme une réponse inattendue.
Une rupture du contrat nécessite un autre préfixe de version. Les routes
historiques de Nuntius et celles de la console restent indépendantes.
`/map-ops/`, `/maps/` et `/replicated/` renvoient toutefois ces mêmes codes
d’erreur. Une écriture de plusieurs entrées, comme `/map-ops/<map>/putAll`, répond
`unknown_outcome` dès qu’elle échoue en route, car une partie a pu être écrite.
