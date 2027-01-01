[English](modularity.md)

<!-- À garder synchronisé avec modularity.md. -->

**Guideline — Simplicité des modules et découpage pour garder le cœur fort**  
*(à appliquer sur Legio et tout futur module)*

### 1. Principe fondateur
Le cœur (`legio-core` + `legio-api`) doit rester **petit, prévisible, testable et indépendant**.  
Tout ce qui n’est pas indispensable au contrat de base (map distribuée + appartenance + partitionnement + réplication + transport) sort.  
Si une fonctionnalité peut vivre dans un module séparé sans forcer le cœur à changer, elle **doit** sortir.

Objectif : qu’on puisse lire, tester et raisonner sur le cœur sans connaître Spring, Kafka, Calcite, Parquet, GraalPy, etc.

### 2. Ce qui appartient au cœur
Uniquement ce qui est requis pour le contrat minimal d’un nœud :

- Appartenance (SWIM) et détection de pannes
- Placement des partitions et migrations
- Stockage local des entrées + réplication de base
- Transport et protocole interne
- Sérialisation compacte par défaut
- API Map (`LegioMap` / `ConcurrentMap`) et opérations atomiques sur une clé
- Mécanismes transverses strictement nécessaires (horloge logique, events de membership/partition, SPI minimale)

Tout le reste est candidat à l’extraction.

### 3. Règles de découpage (non négociables)

| Règle | Application |
|-------|-------------|
| **Zéro dépendance tierce dans le cœur** | Aucune lib externe dans `legio-core` ni `legio-api`. Même “petite”. |
| **Une responsabilité = un module** | Un module = une raison de changer. Pas de “kitchen sink”. |
| **Le cœur ne connaît pas les modules** | Les modules implémentent des SPI ou s’appuient sur l’API publique. Jamais l’inverse. |
| **Dépendances uniquement vers le bas** | Respect strict des couches déjà définies + ArchUnit. Aucune exception “juste pour ce cas”. |
| **Interface étroite** | Un module expose le minimum. Pas de fuite de types internes. |
| **Testabilité isolée** | Un module doit pouvoir être testé avec un cœur mocké ou un cluster minimal. |
| **Pas de logique métier dans le cœur** | Le cœur ne sait pas ce qu’est un dataset, un topic, un fichier, une requête SQL, un near-cache, etc. |

### 4. Critères pour créer (ou garder) un module séparé

Créer / extraire un module dès qu’**au moins une** de ces conditions est vraie :

1. Il introduit une dépendance externe (même optionnelle).
2. Il a son propre cycle de vie ou de configuration.
3. Il n’est pas utilisé par 100 % des déploiements (ex. : Kafka, SQL, Parquet, Python, JCache, métriques Prometheus, console, CLI…).
4. Il augmente significativement la surface de test ou de raisonnement du cœur.
5. Il peut évoluer à un rythme différent du cœur.

Si la réponse est “non” aux cinq, ça peut rester dans le cœur. Sinon, ça sort.

### 5. Ce qui ne doit jamais entrer dans le cœur

- Connecteurs (Kafka, JDBC, Parquet, CSV…)
- Planificateurs / moteurs de requête (Calcite, Dataset engine, Stream processing)
- Intégrations framework (Spring Boot, Quarkus, Micronaut)
- UI / CLI / rapports / console
- Métriques avancées, tracing, OpenTelemetry
- Chiffrement applicatif, near-cache, off-heap (sauf si absolument critique au contrat de base — et même là, préférer un SPI)
- Tout code qui parle HTTP, JSON, YAML, ou qui connaît un format de fichier spécifique

### 6. Processus de revue (obligatoire pour toute PR touchant le cœur ou créant un module)

Avant la fusion, justifier les cinq réponses dans la description de la PR (voir le [modèle](../../.github/pull_request_template.md)).
Si la PR ajoute une SPI au cœur et crée un module, évaluer séparément la SPI et son implémentation.

1. Cette logique est-elle indispensable au contrat minimal (§2) ? Quelle garantie disparaîtrait sans elle ?
2. Un module peut-il la fournir via l’API publique ou une SPI, sans que le cœur dépende de lui ?
3. L’un des cinq critères du §4 s’applique-t-il (par exemple une dépendance externe, un cycle de vie ou une configuration propres) ?
4. Le cœur reste-t-il lisible et testable sans charger les modules facultatifs ? Quel test le montre ?
5. Les tests ArchUnit passent-ils sans assouplissement des règles ? Indiquer la commande et le résultat.

Dans la section `### Modularité`, remplir le tableau du modèle ou écrire cinq réponses numérotées
de 1 à 5 sur des lignes distinctes. Si la PR crée une SPI et son implémentation, prévoir une colonne
pour chacune. Même une modification limitée aux tests, au build ou à la documentation du cœur
mérite une réponse courte indiquant son effet sur le contrat. Le [contrôle de présence](../CONTRIBUTING.fr.md#modularité)
repère les modifications des deux modules du cœur et les nouveaux fichiers `build.gradle` ou
`build.gradle.kts` dans les sous-projets de premier niveau. La revue humaine tranche sur le fond.

**Décider de l’emplacement avec les réponses 1 à 3.**

- **Cœur** envisageable uniquement pour **oui, non, non**, sous réserve des §§3 et 5.
  Pour l’exception du §5 (chiffrement applicatif, near-cache ou off-heap), démontrer que le contrat minimal l’exige et qu’une SPI ne suffit pas.
- **Module séparé** si la réponse 1 est **non**, la 2 **oui** ou la 3 **oui**.
  Si l’API manque, limiter l’ajout au cœur à la SPI minimale et lui appliquer la même grille.

**Dans les deux cas**, les réponses 4 et 5 doivent être **oui**. Toute réponse incertaine bloque la fusion.
Clarifier le choix ou extraire la logique concernée, puis vérifier à nouveau les cinq réponses.

### 7. Exemples concrets pour Legio

| Fonctionnalité | Décision | Raison |
|----------------|----------|--------|
| Map + réplication + SWIM | Cœur | Contrat de base |
| Fichiers répliqués (`legio:`) | Module ou couche très isolée | Pas nécessaire pour 100 % des usages |
| Dataset / SQL / Calcite | Module (`legio-sql`, `legio-dataset-*`) | Dépendances + complexité |
| Kafka source/sink | Module | Dépendance externe |
| Spring Boot starter | Module | Framework |
| Near-cache / off-heap | Module ou SPI | Optimisation, pas contrat |
| CLI / console / reports | Modules | Outils |
| Chiffrement de bout en bout | Préférable en module / wrapper | Le cœur stocke des octets |

### 8. Règle d’or finale
> **Si tu hésites, ça ne va pas dans le cœur.**

Le cœur doit pouvoir tenir dans la tête d’une personne.  
Chaque module doit pouvoir être ignoré sans casser le contrat de base.
