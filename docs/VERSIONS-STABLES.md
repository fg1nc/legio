# Legio | Roadmap par états stables

**Proposition de travail, à arbitrer avec les mainteneurs.** La feuille de route prend la version [1.6.0](../CHANGELOG.md#160) comme point de départ. La numérotation ci-dessous représente un ordre de livraison proposé. Aucune date, publication ou compatibilité future n'est acquise. Chaque ligne de version désigne un produit utilisable même si le programme s'arrête à cet endroit.

Les versions décrivent les fonctionnalités disponibles pour les utilisateurs. Les campagnes d’essai sont décrites séparément dans le [plan de qualification](QUALIFICATION.md).

## Versions

[Architecture Batch et contrat Java](CALCUL-MASSIF.md) · [Feuille de route historique](../ROADMAP.md)

| Version | État visé |
|---|---|
| 1.3.0 | Stabilisation du socle |
| 1.4.0 | Lots liés à une session |
| 1.5.0 | Lots détachés et reprise à chaud |
| 1.6.0 | Calcul durable après extinction |
| 1.7.0 | Partage équitable du cluster |
| 1.8.0 | Workflows durables |
| 1.9.0 | Données événementielles |
| 1.10.0 | Stockage et sauvegardes |
| 1.11.0 | Analytique explicable |
| 1.12.0 | Accès et sécurité |
| 1.13.0 | Exploitation Kubernetes et clients analytiques |
| 1.14.0 | Maps avancées |

## Garanties communes

- Maintenir la compatibilité des API, des clients, du protocole et des données persistées. Prévoir une installation neuve et la migration depuis la version stable précédente. Réserver les ruptures incompatibles aux versions majeures.
- Garder les fonctions optionnelles désactivables. Une application limitée aux maps ne requiert aucune dépendance supplémentaire. Refuser les plans inconnus avant affectation aux anciens membres.
- Préciser les limites, le nombre de membres, les copies requises et les pannes couvertes. Fournir des exemples, des métriques, un diagnostic et une procédure de récupération.
- Les versions correctives corrigent les défauts sans élargir le contrat. Maintenir au minimum la stable courante et la précédente pendant la migration. Proposer 1.6 et 1.9 comme points de maintenance prolongée, sous réserve de capacité de support.

## 1.3.0 — Stabilisation du socle

**Usage livré.** Exploiter les maps, les calculs détachés existants et l'analytique sur une base reproductible.

Consolider modules, TLS à chaud, arrêt sous charge, CSV, Parquet, JDBC, filtres, jointures par diffusion, SQL Studio, suivi des calculs et export OTLP. Centraliser les logs récents avec filtrage des secrets. Comparer les stratégies de jointure. Documenter les droits, les garanties de chaque structure et les limites de redémarrage.

## 1.4.0 — Lots liés à une session

**Usage livré.** Un utilisateur Java distribue un million de scénarios et lit ses résultats sans saturer le client.

Le module [legio-batch](../legio-batch/README.md) exécute une fonction partagée sur une plage d’indices. Il prend en charge les paquets fixes ou adaptatifs, les crédits en paquets et en octets, les erreurs par index, l’annulation et la lecture par curseur. Observatory affiche le débit et les erreurs par membre. La démo Monte-Carlo compare le résultat distribué à une référence séquentielle.

Le mode adaptatif interrompt le lot en cas de perte d’un exécuteur. Il ne propose pas de politique de tentatives configurable. Le curseur reste lié à la session.

## 1.5.0 — Lots détachés et reprise à chaud

**Usage livré.** Soumettre, quitter et retrouver son lot depuis une autre JVM autorisée.

Le module [legio-batch](../legio-batch/README.md) détache un lot sous un identifiant choisi par l’application. Une soumission identique rend le reçu d’origine. L’état, les résultats par pages, la pause, la reprise et l’annulation sont accessibles depuis Nuntius, HTTP, Python et la CLI, avec des droits de lecture et de contrôle séparés et les 32 dernières actions.

Un lot coordonné valide ses résultats par segments de 256 indices au plus. Si le membre qui l’exécute disparaît, un autre reprend après le dernier segment validé. Ce mode demande des votants fixes et des membres embarqués, car `legio-server` n’active pas le service de coordination. La perte complète de l’état en mémoire reste hors contrat.

## 1.6.0 — Calcul durable après extinction

**Usage livré.** Relancer tout le cluster et terminer le même calcul.

Le module [legio-batch](../legio-batch/README.md#figer-le-code-et-les-entrées) fige déjà code, codecs, paramètres et sources, et refuse un cluster qui ne les garderait pas. Les résultats sont publiés par segments, une fois sur le disque de deux membres. Les lots [reprennent seuls après un arrêt complet](../legio-batch/README.md#reprendre-restaurer-et-nettoyer), repartent d’une sauvegarde sur des machines vierges et se nettoient. La console, la commande et les métriques montrent [ce qu’un arrêt ferait recalculer et les pannes encore supportées](../legio-batch/README.md#suivre-un-lot-et-mesurer-le-risque).

## 1.7.0 — Partage équitable du cluster

**Usage livré.** Un calcul prioritaire et des simulations de fond partagent les mêmes machines sans famine.

Priorités avec vieillissement, quotas par application, placement par ressources et localité, vol de plages libres, détection des retardataires, spéculation bornée pour fonctions pures. Ajouter files prioritaires et différées, barrières, limites de débit et estimation du temps restant. Rendre les simulations reproductibles, avec des graines par index et des agrégations stables. Le modèle métier reste dans l'application.

## 1.8.0 — Workflows durables

**Usage livré.** Composer des étapes Batch et Dataset, puis reprendre uniquement les étapes inachevées.

DAG typé, branches parallèles, conditions, dépendances, planification, politique de reprise, historique, filiation, export idempotent et visualisation. Exposer comparaison de runs, consommation par étape, rejeu chronologique des incidents, diagnostic avant arrêt et corrélation des logs.

## 1.9.0 — Données événementielles

**Usage livré.** Alimenter un calcul incrémental depuis les mutations d'une map.

CDC par partition avec positions durables, requêtes continues, files durables, rétention et reprise des abonnements. Ajouter fenêtres de session, file d'erreurs, rejeu temporel, savepoints, évolution des schémas, diagnostic du retard et de la contre-pression. Permettre le redimensionnement à partir d'un savepoint compatible.

## 1.10.0 — Stockage et sauvegardes

**Usage livré.** Récupérer les maps et les arborescences depuis une sauvegarde prise à chaud.

Sauvegarde complète à chaud, sans refuser les écritures. Relecture parallèle du journal. Persistance des métadonnées de fichiers, inventaire et réparation de blocs, collecte des orphelins, grands répertoires, snapshots, versionnement et permissions. Fournir déplacement atomique dans un périmètre défini et surveillance des modifications. Documenter les services exclus de chaque sauvegarde.

## 1.11.0 — Analytique explicable

**Usage livré.** Expliquer et optimiser une requête qui dépasse la mémoire d'un membre.

Statistiques, choix automatique de jointure, clés dominantes, filtrage et projection, JDBC et CSV parallèles, débordement disque borné, réutilisation de datasets, schémas typés et évolution. SQL Studio reçoit EXPLAIN et ANALYZE graphiques, historique, catalogue, vues, autocomplétion et exports. Ajouter fonctions personnalisées autorisées, fonctions analytiques ciblées et pilote JDBC de lecture.

## 1.12.0 — Accès et sécurité

**Usage livré.** Se connecter avec l’identité de son organisation et protéger les données stockées.

Connexion OIDC/OAuth2, signature des artefacts, rotation HMAC, chiffrement serveur au repos, Vault/KMS et rechiffrement progressif. Les membres du cluster restent de confiance.

## 1.13.0 — Exploitation Kubernetes et clients analytiques

**Usage livré.** Déployer, mettre à jour et superviser un cluster sur Kubernetes.

Opérateur Kubernetes, ressources déclaratives, sauvegardes orchestrées, maintenance des votants, compatibilité interversions, superviseur natif, mises à jour progressives et retour arrière. Autoscaling des exécuteurs, puis stockage avec seuils de migration, contraintes de zones et vérification des copies avant retrait. Client Python Batch/Dataset, Pandas, PyArrow et Jupyter.

## 1.14.0 — Maps avancées

Maps avec atomicité par affinité, quotas hors tas par application, historique, index composites, analyse des requêtes, compression adaptative, inspection des écritures incertaines.

## Extensions indépendantes à arbitrer

Ces extensions n’ont pas de version cible. Elles seront étudiées si le besoin est confirmé.

- Collections optionnelles MultiMap, SortedSet, List, HyperLogLog, BloomFilter et séries temporelles
- Échanges analytiques Arrow vectorisés, adaptation des plans, connecteurs Iceberg et Delta Lake, accès BI et passerelle S3
- Clients .NET, TypeScript et Go, intégration Terraform, puis Rust selon demande
- Extensions de stockage FUSE et erasure coding
- Adaptateur RESP limité et collections vectorielles optionnelles

Une extension n'entre jamais dans un correctif. Garder en exploration le GPU, les acteurs, les graphes, le machine learning, les transactions XA, un SQL généraliste et la couverture Redis ou POSIX exhaustive. Une étude concluante précède tout engagement de version.

## Chemin de décision

Pour une équipe focalisée sur le calcul, viser d'abord 1.6.0. Décider ensuite entre débit partagé (1.7), orchestration (1.8) et usages temps réel (1.9) selon les mesures et les demandes. Les chantiers sécurité et sauvegarde peuvent avancer en parallèle. Les dates dépendent de la capacité de développement.

[Feuille de route](../ROADMAP.md) · [Catalogue](CATALOGUE.md) · [Changelog](../CHANGELOG.md)
