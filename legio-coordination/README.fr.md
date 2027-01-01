<!-- À garder synchronisé avec README.md. -->

# legio-coordination

[English](README.md)

Un moteur utilise `Mandates` pour décider quel membre peut valider l’avancement
d’un job. Le module dépend des contrats publics du cœur. Il ne connaît ni le
format des plans ni la manière de recalculer une partition.

## Configurer les votants

Fixez `nodeId` sur chaque votant (`LEGIO_NODE_ID`). Déclarez la même liste `cpVoters("A", "B", "D")`
(`LEGIO_CP_VOTERS=A,B,D`) sur **tous** les membres, clients du registre compris. La liste s’applique à
tous les groupes CP du cluster. Elle remplace la sélection automatique par
`cpMemberCount`. Un membre sans partitions peut voter. Un membre sans moteur
peut répliquer le registre en ajoutant [`legio-raft`](../legio-raft/README.fr.md)
au cœur. Sur les membres équipés de `legio-coordination`, Gradle et Maven
apportent cette dépendance à l’exécution.

Il faut au moins trois identifiants distincts. Tous les votants doivent se
rencontrer au premier démarrage. Ensuite deux sur trois suffisent à valider
une décision. Une suspicion de panne ne modifie jamais la liste.

Le journal Raft persiste sur les membres de données configurés avec des maps
persistantes. Un membre sans partitions garde son journal en mémoire. Après
un redémarrage avec un journal vide, le même `nodeId` ne restitue pas le vote
perdu. Si les votants doivent retrouver leur place après redémarrage, choisissez
des membres de données avec persistance. Le scénario A, B et D teste la perte
d’un membre pendant la vie du cluster.

## Décisions

Le cœur fournit `EngineHost.Registry`, un espace privé par nom et version du
service, dans le groupe Raft `legio.engines`. Le registre compare et remplace
un enregistrement et actualise l’index des jobs actifs dans la même transaction.
Cette décision est répliquée par une machine à états dédiée dans `legio-raft`.
Les maps CP de l’application ne donnent pas accès à ces entrées. Le module
[`legio-cp`](../legio-cp/README.fr.md) est facultatif pour un votant qui participe
uniquement à la coordination des moteurs. Les anciens journaux et instantanés
du registre ne sont pas compatibles avec ce format.

- `create` associe une clé libre au plan, au membre et au mandat 1.
- `claim` compare l’état lu et incrémente le mandat lors du transfert.
- `publish` exige le même propriétaire, le même mandat et la même révision.
  Une décision finale ferme le job et le retire de l’index actif.
- `forget` efface l’enregistrement, s’il n’a pas changé depuis sa lecture. La clé redevient libre.
- Après une réponse perdue, relisez la décision. Le délai écoulé ne permet
  pas de conclure que l’écriture a échoué.

Le moteur contrôle la disponibilité et la réplication des objets référencés.
Les effets externes exigent leurs propres garanties de déduplication.
Voir [la reprise Dataset](../legio-dataset/README.fr.md#reprendre-un-job-après-la-perte-de-c).
