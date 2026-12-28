# Legio face aux grilles de données open source

Comparaison de Legio avec les grilles de données de la JVM les plus proches : Hazelcast,
Apache Ignite (et GridGain, son édition commerciale), Infinispan et Oracle Coherence Community
Edition.

> **À lire avant de citer ce tableau.** La colonne Legio vient de ce dépôt (README, ROADMAP).
> Les autres colonnes résument l'état connu à mi-2026, sans vérification ligne à ligne dans la
> documentation de chaque éditeur. Le partage entre édition gratuite et édition payante change
> souvent : vérifiez-le auprès de chaque éditeur. Dernière mise à jour :
> décembre 2026.

## Tableau

Légende : ✅ disponible dans l'édition libre · 💰 réservé à l'édition payante · — absent.

| | **Legio** | **Hazelcast** (édition libre) | **Apache Ignite** (GridGain = payant) | **Infinispan** | **Coherence CE** |
|---|---|---|---|---|---|
| Licence | Apache 2.0 | Apache 2 pour le socle, nombreuses fonctions payantes | Apache 2 (GridGain : commercial) | Apache 2 | UPL |
| Maturité | **projet jeune, première version publique** | ~15 ans, très répandu | 10 ans et plus, très répandu | ~15 ans, socle de JBoss/WildFly | 20 ans et plus, secteur financier |
| Map distribuée Java (`ConcurrentMap`) | ✅ | ✅ | ✅ | ✅ | ✅ |
| Persistance disque, redémarrage complet du cluster | ✅ | 💰 | ✅ | ✅ (via des stockages) | ✅ |
| Stockage hors tas | ✅ | 💰 | ✅ (par défaut) | ✅ | partiel |
| Mode CP (Raft : verrous à jeton, compteurs) | ✅ | 💰 (depuis la 5.5) | ✅ (Raft dans Ignite 3) | verrous et compteurs, sans Raft | — |
| Requêtes / SQL | prédicats et index, [SQL partiel](../legio-sql/README.md) | ✅ SQL | ✅ **SQL complet** | ✅ langage de requête (Ickle) | ✅ requêtes et index |
| Transactions | maps CP seulement | limitées | ✅ **ACID complètes** | ✅ | partielles |
| Streaming (fenêtres, exactement une fois) | ✅ | ✅ (Jet) | partiel | — | partiel |
| Calcul distribué, jobs, cron | ✅ | ✅ | ✅ | partiel | ✅ |
| API Dataset (type Spark) | ✅ | — | — | — | — |
| Système de fichiers distribué | ✅ | — | — | — | — |
| Python intégré (GraalPy, CPython + Arrow) | ✅ | client seulement | client seulement | client seulement | client seulement |
| mTLS entre nœuds, authentification des clients | ✅ | 💰 | ✅ | ✅ | partiel |
| Chiffrement de bout en bout côté client | ✅ | — | — | — | — |
| Clients sans JVM | ✅ [HTTP](../clients/README.md) (Python, Go, JavaScript, C#, Ruby, Swift) | ✅ protocole binaire | ✅ | ✅ (dont protocole Redis) | partiel |
| Kubernetes | ✅ chart Helm | ✅ opérateur | ✅ | ✅ opérateur | ✅ opérateur |
| Console, ligne de commande | ✅ web, plein écran, CLI | Management Center limité (complet en 💰) | basique | ✅ console web | basique |

## En résumé

- **Hazelcast** est le plus proche : même modèle de map Java distribuée, avec calcul et
  streaming. Legio fournit sous licence Apache 2.0 ce que Hazelcast réserve à l'édition payante :
  persistance, hors tas, mode CP et sécurité.
- **Apache Ignite** est le meilleur choix quand il faut du SQL complet et des transactions ACID :
  il se rapproche d'une base de données distribuée.
- **Infinispan** sert surtout de cache distribué, en particulier dans l'écosystème Red Hat.
- **Coherence CE** est éprouvé depuis longtemps dans la finance, avec moins de fonctions récentes
  dans son édition libre.
- **Propre à Legio** : système de fichiers distribué, API Dataset, Python intégré, chiffrement de
  bout en bout côté client, cœur sans aucune dépendance.
- **Principale faiblesse de Legio** : son jeune âge. Les autres projets ont des années
  d'utilisation en production derrière eux ; Legio publie sa première version et n'a pas encore ce
  recul.
