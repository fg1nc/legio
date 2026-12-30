# Legio HTTP v1

Une application peut lire et modifier une entrée d’une map de chaînes depuis
n’importe quel membre qui expose `legio-server`. Le client a seulement besoin
d’une bibliothèque HTTP. En Python, utilisez [legio-client](python/README.md)
pour manipuler les entrées sans construire les requêtes. Pour une intégration directe,
consultez le [contrat OpenAPI](openapi.yaml) ou les exemples autonomes en
[Python](example.py), [Go](example.go), [JavaScript](example.mjs), [C#](example.cs),
[Ruby](example.rb) et [Swift](example.swift).

## Essayer en local

Depuis la racine du dépôt, démarrer un serveur de test avec un compte qui
peut lire et écrire dans la seule map `cities`. Utiliser un jeton unique en
dehors de cette démonstration et HTTPS pour les connexions distantes.

```sh
mkdir -p build
(umask 077 && openssl rand -hex 32 > build/demo.token) || exit 1
LEGIO_MULTICAST=false LEGIO_HTTP_PORT=8080 LEGIO_HTTP_CLIENTS="demo:$(cat build/demo.token):rw=cities" ./gradlew :legio-server:run
```

Dans un autre terminal à la racine du dépôt, lancer un ou plusieurs clients. Chacun écrit
`Paris` suivi d’un saut de ligne sous une clé unique, vérifie la valeur,
supprime l’entrée et affiche `Legio v1 OK`.

```sh
export LEGIO_URL=http://127.0.0.1:8080
export LEGIO_HTTP_TOKEN="$(cat build/demo.token)"
```

### Avec la bibliothèque Python

Depuis la racine du dépôt, avec Python 3.10+ et les variables ci-dessus, installez
le paquet local puis lancez [l’exemple](example_client.py).

```sh
python3 -m venv .venv
.venv/bin/python -m pip install ./clients/python
.venv/bin/python -I clients/example_client.py
```

Le client gère l’authentification, l’encodage et les statuts HTTP. Voici comment
lire une entrée avec les mêmes variables d’environnement.

```python
import os
from legio_client import Legio

client = Legio(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"])
ville = client.get("cities", "FR")  # None si la clé est absente
```

Pour retrouver les fonctionnalités du client HTTP Java, importez
[`Nuntius`](python/README.md#nuntius) depuis le même paquet. Par exemple,
`client.map("cities").remove("FR")` renvoie la valeur retirée. Le client
`Legio` de la v1 renvoie un booléen avec `delete`.

Après le test, arrêtez le serveur, effacez `build/demo.token` et exécutez `unset LEGIO_HTTP_TOKEN` dans le terminal client.

### Avec les bibliothèques standard

Choisissez la commande correspondant à votre langage. Ces exemples fonctionnent
sans installer le paquet Python.

```sh
python3 -I clients/example.py
go run clients/example.go
node clients/example.mjs  # Node.js 20+
dotnet run --file clients/example.cs  # SDK .NET 10+
ruby clients/example.rb
swift clients/example.swift  # macOS 13+, Swift 6
```

### Configuration commune

| Variable des exemples | Défaut | Rôle |
| --- | --- | --- |
| `LEGIO_URL` | `http://127.0.0.1:8080` | Origine HTTP ou HTTPS du serveur, sans chemin |
| `LEGIO_HTTP_TOKEN` | absent | Jeton du client à envoyer dans `Authorization: Bearer <jeton>` |

Côté **serveur**, `LEGIO_HTTP_TOKEN` désigne le jeton opérateur avec accès
complet. Garder les environnements séparés. Déclarer les comptes limités avec
`LEGIO_HTTP_CLIENTS`. Sans ces deux réglages, le serveur autorise les accès
anonymes. Une autorisation `read=cities` suffit pour GET, `rw=cities` couvre
les trois méthodes. Le serveur compare le nom décodé aux droits du compte.

## Cohérence par requête

L’en-tête facultatif `X-Legio-Consistency` accepte `ONE`, `QUORUM`, `ALL` ou `AVAILABLE`. Le serveur
renvoie le niveau demandé dans le même en-tête. Vérifiez sa présence avant de vous
fier au seuil avec un serveur ancien. Un niveau inconnu donne HTTP 400. Si le seuil
est inaccessible, HTTP 503 peut suivre une écriture partielle. Voir les
[seuils et garanties](../REFERENCE.md#cohérence-par-opération).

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
| 503 | `unknown_outcome` | Résultat de la mutation inconnu, ne pas rejouer automatiquement |
| 503 | `unavailable` | Opération de cluster indisponible |

Après une coupure, un délai dépassé ou un 503, une écriture peut déjà
avoir pris effet. Relire la clé avant de décider de réémettre une mutation,
surtout si plusieurs clients écrivent. La v1 conserve les garanties de la
map distribuée et ne fournit aucun identifiant de déduplication.

Les ajouts compatibles restent sous `/v1/`. Ignorer les en-têtes et champs
JSON inconnus et traiter un statut inconnu comme une réponse inattendue.
Une rupture du contrat nécessite un autre préfixe de version. Les routes
historiques de Nuntius et celles de la console restent indépendantes.
