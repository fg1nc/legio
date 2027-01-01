[Guide de Legio](../README.fr.md) / Exemples · [English](http-clients.md)

<!-- À garder synchronisé avec http-clients.md. -->

# Appeler Legio en HTTP depuis six langages

Une application lit et modifie les entrées d’une map de chaînes avec une simple bibliothèque HTTP,
sans JVM côté client. Le dépôt fournit un exemple autonome en Python, Go, JavaScript, C#, Ruby et
Swift, et une bibliothèque Python. Chaque exemple écrit `Paris` suivi d’un saut de ligne sous une
clé unique de la map `cities`, vérifie la valeur, supprime l’entrée et affiche `Legio v1 OK`.

## 1. Démarrer un cluster

Lancez les deux serveurs du [premier cluster](../guides/getting-started.fr.md). L’API de cet essai
n’exige pas de jeton.

```sh
curl -fsSLO https://raw.githubusercontent.com/fg1nc/legio/main/docker/quickstart.yaml
docker compose -f quickstart.yaml up -d --wait
```

## 2. Lancer un exemple

Depuis une copie du dépôt (`git clone https://github.com/fg1nc/legio.git`), choisissez la commande
de votre langage. Les exemples n’utilisent que la bibliothèque standard.

```sh
python3 -I clients/example.py
go run clients/example.go
node clients/example.mjs  # Node.js 20+
dotnet run --file clients/example.cs  # SDK .NET 10+
ruby clients/example.rb
swift clients/example.swift  # macOS 13+, Swift 6
```

| Variable des exemples | Défaut | Rôle |
| --- | --- | --- |
| `LEGIO_URL` | `http://127.0.0.1:8080` | Origine HTTP ou HTTPS du serveur, sans chemin |
| `LEGIO_HTTP_TOKEN` | absent | Jeton du client à envoyer dans `Authorization: Bearer <jeton>` |

Pour passer par le second serveur, lancez `export LEGIO_URL=http://127.0.0.1:8081`.

## 3. Avec la bibliothèque Python

Depuis la racine du dépôt, avec Python 3.10+, installez le paquet local puis lancez
[l’exemple](https://github.com/fg1nc/legio/blob/main/clients/example_client.py).

```sh
python3 -m venv .venv
.venv/bin/python -m pip install ./clients/python
.venv/bin/python -I clients/example_client.py
```

Le client gère l’authentification, l’encodage et les statuts HTTP. Voici comment lire une entrée.

```python
import os
from legio_client import Legio

client = Legio(os.getenv("LEGIO_URL", "http://127.0.0.1:8080"), token=os.getenv("LEGIO_HTTP_TOKEN"))
ville = client.get("cities", "FR")  # None si la clé est absente
```

Pour retrouver les fonctionnalités du client HTTP Java, importez
[`Nuntius`](../../clients/python/README.fr.md#nuntius) depuis le même paquet. Par exemple,
`client.map("cities").remove("FR")` renvoie la valeur retirée. Le client
`Legio` de la v1 renvoie un booléen avec `delete`.

## 4. Avec un compte limité

Un serveur peut réserver chaque map à des comptes. Démarrez un serveur de test avec un compte qui
peut lire et écrire dans la seule map `cities`. Le lanceur `legio-server` vient des
[archives de la version](../guides/getting-started.fr.md#sans-docker). Depuis une copie du dépôt,
`./gradlew :legio-server:run` le remplace.

```sh
(umask 077 && openssl rand -hex 32 > demo.token) || exit 1
LEGIO_MULTICAST=false LEGIO_HTTP_PORT=8090 LEGIO_HTTP_CLIENTS="demo:$(cat demo.token):rw=cities" legio-server
```

Dans un autre terminal, donnez l’adresse et le jeton aux exemples.

```sh
export LEGIO_URL=http://127.0.0.1:8090
export LEGIO_HTTP_TOKEN="$(cat demo.token)"
python3 -I clients/example.py
```

Sans jeton, le même exemple échoue avec HTTP 401. Avec ce jeton, une autre map que `cities` répond
HTTP 403. Utilisez un jeton unique en dehors de cette démonstration et HTTPS pour les connexions distantes.

Après le test, arrêtez le serveur, effacez `demo.token` et exécutez `unset LEGIO_HTTP_TOKEN LEGIO_URL`
dans le terminal client.

## Et ensuite

Le [contrat HTTP v1](https://github.com/fg1nc/legio/blob/main/clients/README.fr.md) décrit l’encodage des clés, les statuts, les erreurs,
les jetons et la cohérence par requête. Le [contrat OpenAPI](https://github.com/fg1nc/legio/blob/main/clients/openapi.yaml)
en donne la forme lisible par un outil.
