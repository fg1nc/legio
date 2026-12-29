# Rechercher dans une archive depuis Legio Observatory

La vue **Journal → Audit** est commune à `legio-console --ui` et à la page web de `legio-server`.
La section Journal reste disponible sans archive. Elle continue à afficher les incidents locaux du cluster.

## Activer la lecture

Configurez le processus qui héberge la page, puis redémarrez-le.

| Variable | Rôle |
| --- | --- |
| `LEGIO_JOURNAL_PORT` | Port du service HTTP de recherche sur `127.0.0.1` |
| `LEGIO_JOURNAL_TOKEN_FILE` | Fichier protégé contenant un jeton Bearer de service d’au moins 32 caractères |

Le serveur exige un opérateur authentifié. La console exige sa session protégée. Toutes les personnes
disposant de cet accès peuvent lire les journaux exposés par ce jeton. Restreignez l’accès à l’hôte,
protégez le répertoire du jeton et utilisez HTTPS pour les accès distants à l’interface.
Les filtres passent dans les paramètres de l’URL. Ne les enregistrez pas dans les logs du proxy.

Le navigateur utilise seulement les routes de son hôte. Le jeton du service est relu à chaque requête.
Les changements de disponibilité sont détectés au chargement puis toutes les 30 secondes sur une page visible.
En cas de retrait de la capacité, l’onglet disparaît. Il n’y a aucun chargement de code depuis le service.

## Contrat HTTP du service local

| GET sur l’hôte Observatory | GET adressé au service | Réponse JSON |
| --- | --- | --- |
| `/api/observatory/journal/capabilities` | `/v1/capabilities` | `{"version":1,"capabilities":["audit.search"]}` |
| `/api/observatory/journal/events` | `/v1/audit/events` | `{"events":[],"nextBefore":null}` |

Chaque événement porte `journal`, `number`, `time` (ISO 8601), `member`, `actor`, `action`, `result`
et `status`. La recherche utilise l’acteur et le membre exacts, une action exacte ou un préfixe terminé
par `*`, le résultat (`accepted`, `refused`, `error`), la date de début incluse et la date de fin exclue.
Les heures saisies sont locales, les paramètres `since` et `until` sont transmis en UTC.
Un clic sur un membre reprend son identifiant complet. **Page suivante** envoie `nextBefore` dans
`before` avec les mêmes filtres, même si la page intermédiaire ne contient aucune correspondance.
