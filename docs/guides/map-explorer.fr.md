[Guide de Legio](../README.fr.md) / Exploitation · [English](map-explorer.md)

<!-- À garder synchronisé avec map-explorer.md. -->

# Comparer les maps

Dans **Données**, onglet **Maps**, sur le serveur ou dans `legio-console --ui`, comparez les maps applicatives par pages de 20. **Internes** affiche séparément les structures réservées à Legio. **Actualiser** renouvelle l’instantané, même en mode direct. Avec une session limitée, seules les maps autorisées sont comptées et affichées.

1. Repérez les maps volumineuses. Le **volume** mesure les clés et valeurs sérialisées des primaires. La **mémoire estimée** inclut les copies et les marqueurs de suppression. Elle ne représente pas la mémoire totale du processus.
2. Actualisez après une période de trafic. Les lectures additionnent les recherches réussies et infructueuses sur les primaires. Les écritures incluent les suppressions réussies. Les compteurs cumulés appartiennent aux membres présents et peuvent diminuer après un départ.
3. Cliquez sur **Toutes les colonnes**, puis vérifiez le **TTL local** et le **cache local** depuis le membre concerné. Le TTL par défaut peut être remplacé par écriture. Le taux de succès divise les lectures servies en cache par les lectures passant par ce cache. Un cache désactivé et un cache sans lecture sont affichés séparément. Sur une console légère, ces deux colonnes décrivent la JVM de la console.
4. Cliquez sur une map applicative pour consulter ses entrées. La liste ne lit ni clés ni valeurs.

Une map vide apparaît si elle a été ouverte ici ou configurée ici par nom exact. Une map vide ouverte uniquement sur un autre membre peut rester invisible. Un tiret indique une mesure indisponible, par exemple si un membre ne répond pas. En vue partielle, actualisez après le retour des membres.

Pour automatiser la lecture sur le serveur avec vos droits habituels, utilisez `GET /api/maps?details=overview&group=apps&offset=0`. Remplacez `apps` par `system` pour les maps internes. Incrémentez `offset` de la valeur de `limit` à chaque page. Les mesures indisponibles sont absentes, `ttl` est une durée ISO 8601 et `cache: null` indique un cache désactivé.

## Explorer les valeurs JSON

Ouvrez une map depuis **Données**, sur le serveur en lecture seule ou dans la console. **Filtrer les clés** recherche les clés avant la pagination. **Filtrer sur un champ JSON** affiche le champ, **Contient…** et le tri, qui travaillent ensuite dans le navigateur, sur la page reçue de 50 entrées au maximum. Pour traiter l’ensemble de la map, utilisez une requête ou un Dataset.

Par exemple, une commande peut contenir cette valeur texte.

```json
{"client":{"ville":"Lyon"},"articles":[{"prix":12.5}]}
```

1. Sélectionnez une ligne pour voir la structure et la valeur brute. La console reprend aussi la clé et la valeur dans son formulaire d’édition.
2. Cliquez sur **Filtrer sur un champ JSON**, saisissez `client.ville` dans le premier champ, puis `lyon` dans **Contient…**. Le filtre ignore la casse. Les champs absents affichent un tiret et ne correspondent à aucun filtre non vide.
3. Effacez le filtre et essayez `articles.0.prix`, puis **Champ croissant**. Les nombres JSON suivent l’ordre numérique. Les champs absents restent en fin de liste. **Retirer le filtre JSON** rétablit l’ordre des clés et conserve la page.

Le point sépare les champs et les indices de tableau. Les noms contenant un point ne sont pas accessibles par ce chemin. Les suggestions sont limitées à 120 chemins sur huit niveaux. Les valeurs chiffrées, tronquées, illisibles, non structurées ou de plus de 65 536 caractères restent dans leur présentation initiale. La page du serveur limite ses aperçus à 2 000 caractères. Vérifiez la valeur brute pour les grands entiers qui dépassent la précision numérique de JavaScript.

## Suivre la page

Cochez **Suivre en direct** pour relire la page courante toutes les deux secondes, avec les droits de la session en cours. Les champs et le brouillon de la console restent en place. Les badges **Arrivée** et **Modifiée** comparent deux relevés consécutifs sur la même page, d’après les clés et valeurs affichées. Une entrée peut changer de page pendant une redistribution. Les changements entre deux relevés et les suppressions ne forment pas un historique.

La lecture automatique est désactivée par défaut. Elle est suspendue lorsque l’onglet est masqué ou le direct en pause, puis arrêtée à la sortie de la map. Une erreur de lecture vide les lignes et arrête le suivi. Utilisez **Actualiser** après avoir rétabli l’accès, puis réactivez le suivi si nécessaire. Sur les grandes maps, la recherche par clé et les décalages élevés peuvent imposer un parcours important à chaque lecture.
