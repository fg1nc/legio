# Legio | Calcul massif, durable et observable

**Proposition de conception • 1.4 à 1.9**  
Le premier cas métier est une simulation de risque d'un million de scénarios. Le client soumet le soir, quitte la JVM et retrouve le matin un rapport dont chaque contribution est traçable. Une coupure complète peut retarder le rapport. Elle ne doit ni effacer une décision durable ni compter deux fois une contribution.

[Versions stables proposées](VERSIONS-STABLES.md)

## 1. Choisir le bon moteur

| Besoin | Point d'entrée |
|---|---|
| Une tâche courte liée au client | Conserver node.executor().submit |
| Quelques étapes séquentielles détachées | Conserver node.jobs().submitDetached |
| Filtrer, joindre, agréger des tables | Conserver Dataset et SQL |
| Calculer N scénarios indépendants | Ajouter Batch avec sources indexées |
| Relier des étapes métier hétérogènes | Ajouter Workflow au-dessus des moteurs |
| Traiter un flux sans fin | Conserver Streams et ses checkpoints |

Le cœur Java 25 reste minimal. Le nouveau module optionnel legio-batch réutilise legio-compute et legio-coordination. Un petit contrat de contrôle Java 21 permet à Nuntius de soumettre un plan référant du code autorisé, de suivre le job et de lire des pages. L'exécution du code reste sur les membres équipés. Les noms Java et les routes décrits ici sont des propositions.

## 2. Architecture cible

~~~text
  Membre Java 25        Nuntius Java 21 / CLI / Observatory
         │                          │ HTTP authentifié
         └──────────────┬───────────┘
                  Service Batch
              admission et droits
                        │
            Coordinateur élu par job ─────► registre legio.engines
             planifie, valide, reprend      Mandates + Raft
                 │            ▲             mandat, révision, racine
           crédits / baux     │ références
                 ▼            │
             Exécuteurs A, B, C ──────────► stockage des objets
             CPU, mémoire, I/O              entrées, code, segments
                        │                   manifestes immuables
                        └────► événements, métriques, traces OTLP
~~~

**Une autorité logique par job.** Le coordinateur peut changer. Le client ne possède aucun état indispensable après réception du reçu. Le registre existant fournit create, claim et publish avec contrôle du propriétaire, du mandat et de la révision. Les agents d'exécution ne modifient jamais directement la décision.

**Une séparation stricte des données.** Raft porte une référence à la racine du manifeste courant, les compteurs validés, la politique, le statut et le mandat. Chaque racine référence des pages immuables, des plages validées, les erreurs définitives et les segments de résultats. Modifier une plage ne réécrit que les pages concernées et leurs ancêtres. Les données volumineuses restent hors du journal de consensus.

**Déploiement durable minimal proposé.** Trois votants de données à identité fixe et journal persistant, sur trois machines indépendantes. Deux confirmations disque sur des machines distinctes par objet au minimum. Les exécuteurs peuvent être sans état. Un membre lite à journal volatil ne satisfait pas ce profil. Tester que les répertoires, identités et formats concordent avant admission. Une panne de machine laisse deux votes et au moins un exemplaire de chaque objet. Réparer la réplication avant de revendiquer à nouveau la même tolérance. La perte simultanée des deux exemplaires reste hors garantie.

## 3. Contrat de service

| Profil | Après départ du client | Après perte du coordinateur | Après arrêt total |
|---|---|---|---|
| SESSION, 1.4 | Pas de garantie | Échec explicite permis | Aucune reprise |
| DETACHED, 1.5 | Poursuite | Reprise si quorum et objets disponibles | Aucune garantie |
| DURABLE, 1.6 | Poursuite | Reprise sous les mêmes conditions | Reprise après restauration du quorum et des objets persistés |

Exiger le profil explicitement pour les traitements critiques. Refuser avant acceptation si les prérequis manquent. Aucune rétrogradation silencieuse. Les profils décrivent la conservation du job, indépendamment de la politique de rétention des résultats.

**Invariant.** Chaque couple (job, étape, index logique) contribue au plus une fois au résultat publié. Une exécution peut se répéter. Les effets externes nécessitent un destinataire idempotent, une transaction métier ou une boîte d'envoi transactionnelle. Utiliser comme clé métier le triplet stable, jamais le numéro de tentative. Une action externe arbitraire ne bénéficie d'aucune garantie d'unicité.

## 4. Du reçu à la publication

1. Le client choisit un identifiant dans son espace applicatif. Le serveur compare les définitions canoniques, incluant artefact, paramètres, version des sources, politique et droits. Même identité et définition identique donnent le même reçu. Un contenu différent donne CONFLICT. Autoriser la lecture avant de divulguer l'existence d'un job.
2. Résoudre chaque version de code et de données. Pour DURABLE, figer le JAR, ses dépendances, ses codecs et le snapshot d'entrée ou garantir leur disponibilité immuable. Refuser une map mutable sans snapshot et une lambda capturant du contexte non reproductible.
3. Écrire les objets avec vérification d'intégrité et confirmations de persistance. Créer ensuite la décision dans le registre. Le reçu durable n'est envoyé qu'après les deux opérations. Réponse perdue ou UnknownOutcomeException impliquent une relecture ou la même soumission avec le même identifiant.
4. Le coordinateur attribue des plages avec mandat, tentative et échéance. Chaque exécuteur écrit ses segments provisoires et renvoie leur référence. Un résultat tardif doit encore correspondre au mandat et à la tentative autorisés.
5. Le coordinateur déduplique par index, prépare un nouveau manifeste durable puis publie sa racine par comparaison de révision. Regrouper les validations pour amortir Raft. En cas de conflit, relire la racine avant toute nouvelle décision. Une réponse perdue après publication ne justifie aucun second ajout.
6. La réduction finale parcourt les segments validés dans un ordre défini. Publier atomiquement la référence du rapport et l'état terminal. Le lecteur ne voit jamais un rapport partiel marqué réussi.
7. À expiration, conserver un marqueur d'identité pendant la fenêtre de rejeu documentée. Retourner EXPIRED. Collecter les objets inaccessibles après délai de grâce, en protégeant les soumissions en cours, lecteurs actifs, sauvegardes et manifestes retenus. Ne jamais collecter sur une vue minoritaire.

### États et commandes

~~~text
ACCEPTED → QUEUED → RUNNING → FINALIZING → SUCCEEDED
                      │           └───────→ COMPLETED_WITH_ERRORS
                      ├→ PAUSING → PAUSED → QUEUED
                      ├→ RECOVERING → QUEUED
                      └→ BLOCKED → RECOVERING
État actif → CANCELLING → CANCELLED  ou  FAILED
~~~

PAUSED signifie qu'aucune nouvelle plage n'est émise et que les tentatives restantes sont achevées ou invalidées. Annuler invalide les tentatives et demande une interruption coopérative. La première décision terminale validée gagne. La perte du quorum suspend les publications. L'interface présente la dernière révision connue comme obsolète. BLOCKED identifie une dépendance manquante dès qu'une décision peut être inscrite. Une attente client expirée ne change pas le job.

## 5. Passer à un million de scénarios

Générer les indices par plage [début, fin[. Ne construire ni un million de lambdas ni un million de futures. Distinguer unité métier, paquet de transport et groupe de validation. Un paquet peut être redécoupé sans modifier les identités métier.

- Chaque membre annonce les créneaux libres, la mémoire réservée, le volume en vol et les données locales. L'exécuteur demande du travail quand il dispose de crédits. Borner aussi les files de publication et les octets en attente.
- Démarrer par petits paquets. Viser initialement 250 ms par paquet, avec une moyenne mobile du temps par scénario. Borner entre 1 et 4 096 éléments, 1 Mio par envoi et deux paquets en vol par créneau. Ce sont des réglages de départ à mesurer. Réduire les tailles en fin de lot.
- Favoriser la localité, puis répartir les créneaux entre applications par partage pondéré avec vieillissement des demandes. Le vol de travail commence par les plages non démarrées. Réattribuer une plage active implique d'invalider sa tentative précédente.
- Distinguer panne transitoire, exception métier et incompatibilité de code. Limiter les tentatives, espacer les reprises avec délai aléatoire et conserver le budget consommé dans le profil durable. Réserver les tentatives par groupe avant envoi. Un crash peut consommer une tentative sans exécution.
- Limiter la spéculation aux fonctions déclarées pures, avec budget distinct. Pour du code tiers, exiger un processus isolé avec limites système. Les budgets dans une JVM partagée sont coopératifs.
- Regrouper les publications, par exemple toutes les secondes ou après 64 segments. Un tampon plein ralentit les exécuteurs. Les travaux achevés mais non publiés peuvent être rejoués.

**Exemple de dimensionnement, sans valeur de benchmark.** Un million de scénarios à 20 ms CPU représentent 20 000 secondes CPU. Avec 128 cœurs disponibles, le minimum théorique vaut 156,25 s. À 70 % d'efficacité, compter environ 223 s avant frais supplémentaires. À 1 Kio par sortie, les données brutes occupent environ 977 Mio, puis 1,91 Gio avec deux copies, hors métadonnées et temporaires. Une page de 1 000 résultats suffit pour un lecteur séquentiel. À 256 créneaux et deux paquets par créneau, 512 paquets au plus circulent simultanément, sous réserve du plafond global en octets.

## 6. API Java cible

Le contrat BatchApi.java en annexe précise les interfaces. L'exemple suppose qu'une application autorisée a enregistré le calcul alm/scenario en version immuable v7. Le client transmet des références, jamais du code arbitraire via HTTP.

~~~java
var spec = new BatchSpec<>(
    new TaskRef<>("alm/scenario", "v7", Loss.class),
    new Range(0, 1_000_000L),
    "snapshot:portefeuille/2026-12-24/v3", 42L,
    Durability.DURABLE, FailurePolicy.FAIL_FAST,
    new Limits(256, 3, Duration.ofMinutes(2)), Duration.ofDays(30));

Receipt receipt = batches.submit("risque/cloture-2026-12-24", spec);
// Le client peut quitter après confirmation.
~~~

~~~java
var run = batches.open("risque/cloture-2026-12-24", Loss.class);
Progress p = run.status();
if (p.state() == State.SUCCEEDED) {
    try (var rows = run.results(1_000)) {
        while (rows.hasNext()) report.accept(rows.next());
    }
}
~~~

Pour un lot lié au membre, proposer aussi node.executor().submitBatch(lot) avec des Mandatum existants. Réserver join() matérialisant une liste aux petits lots soumis avec une limite explicite. Pour un lot massif, lire les sorties par curseur épinglé à une révision, dans l'ordre des indices. En mode COLLECT_ERRORS, retourner une erreur structurée à chaque index définitivement échoué. En mode FAIL_FAST, arrêter dès la première erreur définitive et interdire la publication du rapport complet.

**Reproductibilité.** Dériver la graine de chaque scénario de la graine globale et de son index. Fixer la version du modèle et du portefeuille. Pour les agrégations flottantes, conserver un arbre de réduction déterministe indépendant de l'ordre des réponses. Tester le résultat contre un calcul séquentiel de référence avec tolérance métier définie. Les quantiles ne s'obtiennent pas par moyenne des quantiles des paquets.

## 7. Pannes à injecter

| Injection | Comportement attendu | Preuve |
|---|---|---|
| Client tué avant le reçu | Même demande retrouvée ou créée une seule fois | Un identifiant et une décision |
| Exécuteur tué après écriture provisoire | Reprise des indices non validés | Aucun doublon dans la racine |
| Coordinateur perdu après publication | claim puis relecture du manifeste | Aucune contribution déjà validée réappliquée |
| Ancien coordinateur reconnecté | Publication refusée sur ancien mandat | Compteur de rejets et trace |
| Perte de majorité | Pas de succès spéculatif | Révision figée jusqu'au quorum |
| Arrêt brutal de toutes les JVM | Récupération des décisions persistées | Même rapport de référence |
| Disque plein pendant le commit | Pas de reçu ou validation non confirmée | Relecture et diagnostic de capacité |
| JAR ou snapshot absent | Blocage explicite | Aucun repli sur la dernière version |
| Annulation contre dernière publication | Une seule issue terminale | Historique des révisions |
| Collecte pendant lecture | Segments du curseur conservés | Lecture complète sans trou |

**Exemple de reprise.** Sur 1 000 000 d'indices, 612 000 sont publiés, 8 000 ont produit des résultats provisoires et 380 000 restent à lancer. Après extinction, le nouveau propriétaire charge la racine et retrouve 612 000 contributions. Il reste 388 000 indices à traiter ou à revalider. Un résumé local annonçant 620 000 calculs terminés ne fait pas foi.

## 8. Observatory et exploitation

L'écran d'un job doit répondre à trois questions. Que reste-t-il réellement à faire ? Quelle ressource limite le débit ? Que se passera-t-il si un membre est arrêté ?

~~~text
risque / cloture-2026-12-24                  DURABLE    RUNNING
Validés   612 000 / 1 000 000   61,2 %      Échecs définitifs    0
En attente de publication       8 000       Tentatives rejouées 73
Débit validé sur 60 s           4 300/s     ETA conditionnelle  90 s
Mandat 7    Révision 319    Quorum 3/3     Dernière validation  0,8 s
~~~

- **Progression** = (succès validés + erreurs définitives validées) / total, avec compteurs séparés. Une annulation reste à sa progression réelle. Pour une source de taille inconnue, afficher le débit sans pourcentage inventé.
- **Temps restant** = travail restant / débit validé lissé. Masquer l'estimation au démarrage, pendant une pause, une panne ou une trop forte variabilité. Expliquer le calcul.
- **Par membre** afficher files, créneaux, CPU, GC, mémoire réservée, trafic, temps de calcul p50/p95/p99 et temps passé à attendre la publication. Identifier les membres saturés et le coût des transferts.
- **Chronologie** relier changement de mandat, perte de quorum, GC, erreurs, retries, pauses et publications. Afficher l'auteur des commandes, le motif et la révision. Conserver un échantillon borné de tâches lentes.
- **Métriques** proposer legio_batch_committed_total, legio_batch_attempts_total, legio_batch_inflight_bytes, legio_batch_commit_seconds et legio_batch_queue_seconds. Utiliser des dimensions bornées par moteur, profil et issue. Réserver les identifiants de job, de paquet et de tentative aux logs et traces. Aucun paramètre métier sensible en clair.
- **Alertes initiales** absence de progression pendant cinq minutes avec travail restant, perte de quorum immédiate, réplication insuffisante, disque libre sous 15 %, taux de rejeu supérieur à 5 % sur dix minutes. Ajuster aux durées métier.
- **Contrôle** exposer les mêmes opérations par Java, CLI et HTTP sous /v1/batches. PUT par identifiant, GET état, événements paginés après séquence, résultats par curseur et commandes conditionnées par révision. Séparer lecture de statut, lecture de résultats, contrôle et administration. Après interruption d'un flux d'événements, relire le statut si la séquence a expiré.

## 9. Évoluer vers les workflows

Un workflow référence des étapes versionnées, chacune avec des entrées immuables et un moteur explicite. Pour un calcul de risque, figer le portefeuille, exécuter en parallèle les scénarios central et stressé, joindre les deux rapports par Dataset, puis exporter. Vérifier les cycles et les types à la soumission. Chaque étape dérive un identifiant stable du workflow et de son nom. Une étape démarre lorsque ses prédécesseurs ont publié leur manifeste. Après panne, réouvrir les jobs enfants existants avant d'en créer. Une modification de modèle produit un nouveau run avec filiation et invalide ses descendants. Un export externe reste soumis à son propre contrat d'idempotence.

## 10. Mesurer avant d'optimiser

Comparer sur les mêmes machines exécution locale, submit unitaire, paquets fixes et adaptatifs. Faire varier 1, 3 et 8 exécuteurs, coûts de 1 ms, 20 ms et 2 s, sorties de 64 octets et 64 Kio, distribution uniforme puis 1 % de tâches 100 fois plus lentes. Mesurer débit validé, efficacité par cœur, p99, mémoire maximale, volume réseau, coût Raft, volume rejoué et temps de reprise. Publier matériel, JVM, données, versions, graines et résultats bruts. N'introduire plusieurs coordinateurs par job que si les mesures démontrent une saturation persistante après regroupement des validations.

## Références du dépôt

[Lots de tâches](LOTS-DE-TACHES.md) · [Calcul autonome](CALCUL-AUTONOME.md) · [Mandats et persistance Raft](../legio-coordination/README.md) · [Calcul existant](../legio-compute/README.md) · [Jobs détachés](../README.md#calcul-détaché)

## Annexe · BatchApi.java

~~~java
import java.time.Duration;
import java.util.Iterator;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

// Contrat proposé, Java 21+. Aucun moteur ni transport implémenté.
public interface BatchApi {
    enum Durability { SESSION, DETACHED, DURABLE }
    enum FailurePolicy { FAIL_FAST, COLLECT_ERRORS }
    enum State { ACCEPTED, QUEUED, RUNNING, PAUSING, PAUSED, RECOVERING, BLOCKED,
        FINALIZING, CANCELLING, CANCELLED, FAILED, SUCCEEDED, COMPLETED_WITH_ERRORS }
    record TaskRef<T>(String name, String immutableVersion, Class<T> output) {}
    record Range(long fromInclusive, long toExclusive) {
        public Range {
            if (fromInclusive < 0 || toExclusive <= fromInclusive)
                throw new IllegalArgumentException("Invalid range");
        }
    }
    // maxAttempts inclut la première tentative.
    record Limits(int parallelism, int maxAttempts, Duration attemptTimeout) {}
    record BatchSpec<T>(TaskRef<T> task, Range range, String snapshot, long seed,
        Durability durability, FailurePolicy failurePolicy, Limits limits,
        Duration resultRetention) {}
    record Receipt(String id, long revision, Durability durability) {}
    record Progress(State state, long revision, long total, long committedSuccesses,
        long committedFailures, long pendingPublication, long retries,
        Optional<Duration> estimatedRemaining) {}
    record Event(long sequence, long revision, String type, String reason) {}
    sealed interface Outcome<T> permits Success, Failure { long index(); }
    record Success<T>(long index, T value) implements Outcome<T> {}
    record Failure<T>(long index, String code, String message) implements Outcome<T> {}
    interface Cursor<T> extends Iterator<Outcome<T>>, AutoCloseable {
        @Override void close();
    }
    interface Run<T> {
        Progress status();
        Progress await(Duration timeout) throws TimeoutException, InterruptedException;
        Cursor<T> results(int pageSize);
        AutoCloseable follow(long afterSequence, Consumer<Event> listener);
        Receipt pause(long expectedRevision);
        Receipt resume(long expectedRevision);
        Receipt cancel(long expectedRevision);
    }
    <T> Receipt submit(String id, BatchSpec<T> spec);
    <T> Run<T> open(String id, Class<T> output);

    // Contrat installé sur l'exécuteur, distinct du contrat de contrôle.
    interface ScenarioContext {
        String jobId();
        long index();
        long scenarioSeed();
        String snapshot();
        boolean cancellationRequested();
    }
    @FunctionalInterface interface Scenario<T> {
        T evaluate(ScenarioContext context) throws Exception;
    }
    record Loss(long cents) {}
    static Receipt submitAlm(BatchApi batches) {
        var spec = new BatchSpec<>(
            new TaskRef<>("alm/scenario", "v7", Loss.class),
            new Range(0, 1_000_000L), "snapshot:portefeuille/2026-12-24/v3", 42L,
            Durability.DURABLE, FailurePolicy.FAIL_FAST,
            new Limits(256, 3, Duration.ofMinutes(2)), Duration.ofDays(30));
        return batches.submit("risque/cloture-2026-12-24", spec);
    }
    static void readAlm(BatchApi batches, Consumer<Outcome<Loss>> report) {
        var run = batches.open("risque/cloture-2026-12-24", Loss.class);
        if (run.status().state() != State.SUCCEEDED)
            throw new IllegalStateException("Full report unavailable");
        try (var rows = run.results(1000)) {
            while (rows.hasNext()) report.accept(rows.next());
        }
    }
}
~~~
