[Guide de Legio](../README.fr.md) · [English](observatory-views.md)

<!-- À garder synchronisé avec observatory-views.md. -->

# Ajouter une vue à Legio Observatory

La page de `legio-console --ui` et celle de `legio-server` acceptent les mêmes modules locaux facultatifs.
Sans configuration, aucune vue supplémentaire n’est chargée. Les fonctions natives restent indépendantes des modules.

## Installation

Définissez `LEGIO_OBSERVATORY_VIEWS` avec les chemins absolus des JAR autorisés, séparés par
`:` sur Unix et `;` sous Windows. Redémarrez l’hôte concerné après ajout, remplacement ou retrait d’un JAR.

**Installez uniquement des modules de confiance.** Le code Java s’exécute avec les permissions du processus,
peut lire les requêtes de l’utilisateur, et son JavaScript s’exécute dans l’origine de la page.
Protégez les JAR et leurs dossiers contre les modifications. Le chargeur distinct limite les conflits de classes
sans isoler les permissions. Les fichiers ne sont pas téléchargés depuis un autre membre.

La console utilise sa session locale. Le serveur requiert un opérateur authentifié, même sur la boucle locale.
Un module absent, mal formé ou indisponible ne doit pas rendre le reste de l’interface inaccessible.

## Contrat version 1

Fournissez un JAR autonome sans entrée `Class-Path`, avec un manifeste comme celui-ci.

```text
Manifest-Version: 1.0
Observatory-View: example
Observatory-Handler: org.example.ViewHandler
```

L’identifiant commence par une lettre minuscule ASCII, puis accepte des minuscules, chiffres et tirets,
sur 48 caractères au maximum. Le premier module valide pour un identifiant est retenu.
Le gestionnaire public implémente `com.sun.net.httpserver.HttpHandler` avec un constructeur public sans argument.
Le chargeur a pour parent le chargeur de plateforme. Utilisez les API du JDK. Prévoyez des requêtes concurrentes.

- `GET /api/observatory/views` renvoie `{"version":1,"views":["example"]}`.
- `GET /api/observatory/views/example/view.js` sert le module ES présent à la racine du JAR (512 Kio maximum).
- `GET /api/observatory/views/example/<nom>` est transmis au gestionnaire. Le nom suit les règles d’identifiant.
  Validez chaque chemin et paramètre, limitez les réponses et appliquez les droits requis sur chaque requête.

Le fichier `view.js` exporte une fabrique synchrone. Exemple minimal utilisant les composants de la page.

```js
export function create({ h, page, request }) {
  return {
    section: "events",
    title: "Exemple",
    async available() { return (await request("status")).ready === true; },
    view() { return page(null, h("p", {}, "Service disponible")); }
  };
}
```

La section est la première route du groupe (`cluster`, `members`, `partitions`, `maps`, `datasets`, `events`).
Le fragment est `#view-example`. La fonction `request` lit le JSON d’une route du module via la session existante.
Les fonctions `h`, `page` et `num` construisent un élément, une page et un nombre formaté. Conservez l’élément
entre les appels à `view()` pour préserver les saisies lors des rafraîchissements.
Le contrôle facultatif `available()` s’exécute au chargement et toutes les 30 secondes sur la page visible.
Renvoyez `false` quand la vue ne doit pas être proposée. Laissez remonter l’erreur d’une requête : la vue est installée, mais son service ne répond pas.

| Résultat | Ce que fait la page |
| --- | --- |
| `true` | Affiche l’onglet et l’élément de `view()`. |
| Une erreur, ou aucune réponse en 10 secondes | Garde l’onglet. Nomme l’erreur au-dessus de l’élément de `view()` et réessaie toutes les 30 secondes, ou aussitôt avec le bouton « Réessayer ». |
| Une erreur de statut 401 ou 403 | Même message, mais l’élément de `view()` quitte la page. |
| `false`, ou une vue que l’hôte ne liste plus | Retire l’onglet et appelle `dispose()` si fournie. |

Une erreur de `request` porte le statut HTTP dans `status`. Son message est le champ `error` de la réponse JSON : écrivez-y la cause.
Utilisez `dispose()` pour annuler les requêtes et effacer les résultats.
Le contrôle d’affichage ne remplace jamais l’autorisation côté serveur.

### Nommer une édition

Un module qui distribue une édition de Legio peut la présenter dans la page **À propos** et au pied du menu.
Ajoutez une fonction facultative `about()` à l’objet de la vue.

```js
about() {
  return {
    name: "Legio Example", version: "1.2.0", built: "2027-01-01T09:20:41Z", image: "banner",
    facts: [["Licence", "Active"]], links: [["Documentation", "https://docs.example.org/"]]
  };
}
```

`name` et `version` sont obligatoires. `built` est une date ISO 8601. `image` est le nom d’une route du module, qui répond
avec l’image, de 1856 × 736 pixels. `facts` et `links` sont des paires de chaînes. Un lien commence par `https://` ou `#`.
La page appelle `about()` à chaque rafraîchissement : répondez de mémoire, avec `null` tant que rien n’est connu. La
première vue qui répond est affichée.
