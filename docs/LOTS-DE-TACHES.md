# Lots de tâches · Idée inspirée de JPPF

**Note de réflexion d’origine.** Le module [`legio-batch`](../legio-batch/README.md) reprend cette idée depuis
la 1.4. Les noms d’API ci-dessous sont ceux de la proposition, pas ceux du module. Ce document complète la [feuille de route du calcul distribué](CALCUL-AUTONOME.md).

> **En bref** — Soumettre en une fois des milliers de tâches indépendantes, laisser le cluster
> composer les paquets envoyés à chaque membre, puis récupérer un résultat ou une erreur **par tâche**.

[Besoin](#le-besoin) · [JPPF](#ce-que-fait-jppf) · [Existant](#ce-que-legio-sait-déjà-faire) ·
[API](#à-quoi-ressemblerait-lapi) · [Répartition](#comment-répartir-les-tâches) ·
[Pannes](#que-se-passe-t-il-en-cas-de-panne-) · [Exemple](#exemple--un-calcul-de-risque) · [Étapes](#par-où-commencer) ·
[Questions ouvertes](#questions-ouvertes)

## Le besoin

J’ai 10 000 lignes et un calcul coûteux à faire sur chacune, avec quatre membres de données.
Je veux décrire le calcul d’une ligne sans choisir le découpage, ni perdre 9 999 résultats
parce qu’une ligne est invalide.

L’idée vise les calculs dont **le temps se passe dans le processeur** et dont la durée varie d’une
tâche à l’autre, comme la valorisation de contrats, des simulations ou des rendus. Pour des données
déjà dans une map, `Dataset` et `aggregate` restent préférables, car ils calculent sur place.

## Ce que fait JPPF

[JPPF](https://github.com/jppf-grid/JPPF) est une grille de calcul Java sous licence Apache 2.0.
Le dernier commit de sa branche `master` date de novembre 2021
([f7d0ddf](https://github.com/jppf-grid/JPPF/tree/f7d0ddf)).

Un `JPPFJob` contient des `Task` indépendantes. Le client le soumet à un driver, qui distribue
les tâches aux nœuds par paquets.

```java
public class CalculLigne extends AbstractTask<Double> {
    private final Ligne ligne;
    public CalculLigne(Ligne ligne) { this.ligne = ligne; }
    @Override public void run() { setResult(calculer(ligne)); }
}

JPPFJob job = new JPPFJob();
job.setName("calcul-lignes");
for (Ligne ligne : lignes) job.add(new CalculLigne(ligne));
job.getSLA().setPriority(10).setMaxNodes(4);

for (Task<?> tache : client.submit(job)) {
    if (tache.getThrowable() != null) { /* cette tâche a échoué */ }
}
```

| Idée de JPPF | Intérêt pour Legio | Proposition |
|---|---|---|
| Le job regroupe des tâches | Une seule soumission, un seul suivi, une seule annulation | Reprendre |
| Chaque tâche porte son résultat ou son exception | Une ligne invalide n’annule pas le lot | Reprendre |
| Un `Bundler` fixe la taille des paquets et l’ajuste selon les temps mesurés | Un membre rapide reçoit plus de travail | Reprendre le principe |
| Le `JobSLA` règle priorité, nombre de nœuds, expiration | Partager le cluster entre plusieurs calculs | Reprendre quelques réglages, plus tard |
| Un `DataProvider` partage des données entre les tâches | Éviter de copier les mêmes paramètres dans chaque tâche | Étudier la réutilisation de `Datasets.on(node).broadcast(x)` |
| Des tâches peuvent dépendre d’autres tâches | Exprimer un DAG | Laisser au [jalon 4](CALCUL-AUTONOME.md#4-composer-et-répartir-les-tâches-métier) |
| Un driver reçoit et distribue les jobs | Rôle dédié, contraire aux [principes de Legio](../ROADMAP.md) | Écarter |
| La tâche est un objet modifié par `setResult` | `Mandatum<R>` renvoie déjà sa valeur | Écarter |

Il s’agit de reprendre des idées. La compatibilité avec l’API JPPF n’est pas un objectif.

## Ce que Legio sait déjà faire

| API actuelle | Ce qui convient | Ce qui manque pour ce besoin |
|---|---|---|
| `executor().submit(tâche)` | Un futur et une erreur par tâche, relance si le membre part | Un envoi par tâche, à tour de rôle sans tenir compte de la vitesse. Suivi du lot à écrire soi-même. |
| `Datasets.on(node).fromCollection(lignes, n).map(…)` | Découpage en `n` tranches, reprise, relance des tâches lentes | `n` à choisir soi-même. Une exception fait échouer le job. |
| `executor().aggregate(…)` | Calcul au plus près d’une map | Demande une map et une réduction |
| `jobs().submit(id, tâche)` | Survit au départ du soumetteur | Une seule tâche, sur un seul membre |

**À vérifier avant d’ajouter une API.** Avec `Dataset`, la fonction peut intercepter l’exception
et renvoyer un objet « résultat ou erreur ». Si cette solution et un bon choix de `n` suffisent,
un guide coûtera moins cher qu’un nouveau moteur.

## À quoi ressemblerait l’API

**Pseudo-Java, à concevoir.**

```java
Batch<Double> lot = Batch.<Double>named("calcul-lignes")
        .bundling(Bundling.adaptive());          // ou Bundling.fixed(100)
for (Ligne ligne : lignes) {
    lot.add(ctx -> calculer(ligne));             // un Mandatum<Double>, Ligne est Serializable
}

BatchRun<Double> run = legio.executor().submitBatch(lot);
run.onProgress(p -> log.info("{}/{}", p.done(), p.total()));

for (TaskResult<Double> r : run.join()) {        // dans l’ordre d’ajout
    if (r.failed()) log.warn("tâche {}", r.index(), r.error());
    else total += r.value();
}
```

- `join()` se termine normalement même si des tâches ont échoué. Il échoue si le lot lui-même
  ne peut pas aboutir, par exemple sans membre de données disponible.
- `run.cancel()` interrompt au mieux les tâches en cours et n’envoie plus de paquets.

Une variante sépare la fonction des entrées. Elle évite de sérialiser 10 000 lambdas et se lit
comme un `map`, mais impose le même calcul à toutes les tâches.

```java
BatchRun<Double> run = legio.executor().submitEach(lignes, (ctx, ligne) -> calculer(ligne));
```

## Comment répartir les tâches

Le membre qui soumet coordonne son lot. Il n’existe aucun driver permanent.

```text
 Soumetteur                     Membres de données
 10 000 tâches ── paquet ─────► A   rapide  ──► paquets plus gros
               ── paquet ─────► B
               ── paquet ─────► C
               ── paquet ─────► D   lent    ──► paquets plus petits
               ◄── résultats et durée de chaque paquet ──
```

1. Envoyer un petit paquet à chaque membre, au moins une tâche par emplacement de calcul.
2. À chaque réponse, mettre à jour le temps moyen par tâche de ce membre.
3. Calculer le paquet suivant pour viser une durée donnée, par exemple 500 ms, sans dépasser
   une part du travail restant. Les paquets rétrécissent donc vers la fin.
4. Garder un paquet d’avance par membre pour éviter qu’il attende le réseau.

**Exemple.** Si A met 5 ms par tâche et D 20 ms, un paquet de 500 ms contient environ 100 tâches
pour A et 25 pour D, avec un seul emplacement de calcul par membre.

Viser une durée est une adaptation du principe de JPPF. Son algorithme `ProportionalBundler`
répartit une taille totale selon les temps moyens mesurés sur les nœuds. Les deux approches
sont à comparer.

## Que se passe-t-il en cas de panne ?

| Événement | Comportement proposé |
|---|---|
| Une tâche lève une exception | Son `TaskResult` porte l’erreur. Les autres continuent. Pas de relance automatique. |
| Un membre de calcul part | Ses tâches sans réponse repartent ailleurs. Une tâche peut donc s’exécuter deux fois. |
| Deux réponses arrivent pour une tâche | La première est retenue, l’autre ignorée. |
| Une tâche fait tomber chaque membre qui l’exécute | Après un nombre borné de tentatives, elle est déclarée en échec. |
| Le soumetteur part | Dans un premier temps, le lot est perdu, comme pour `submit`. La reprise relève du [calcul détaché](CALCUL-AUTONOME.md#contrat-proposé). |

## Exemple : un calcul de risque

Un moteur de risque calcule les flux de chaque opération d’un portefeuille, sous un scénario
central puis sous des scénarios de taux choqués. Il en déduit ensuite les indicateurs et les états.
C’est un bon candidat : le calcul est lourd et un calcul séquentiel sert de référence.

Pour absorber des portefeuilles plus gros en ajoutant des membres, découper par portefeuille.
Le nombre de scénarios ne grandit pas avec le portefeuille : avec sept tâches, un huitième membre
ne sert à rien et chaque tâche s’alourdit. Des tranches d’opérations gardent au contraire une taille
stable. Il faut aussi éviter de rassembler tous les flux sur un seul membre, sinon sa mémoire
deviendra la limite.

### Découper par portefeuille ou par scénario ?

| Découpage | Avantage | Limite |
|---|---|---|
| Par scénario | Le plus simple à raccorder. Les flux d’un scénario ne dépendent pas de ceux des autres. | Sept scénarios donnent au plus sept tâches. Sur quatre membres, l’un en reçoit une, les autres deux. |
| Par portefeuille | Autant de tâches que voulu, donc meilleur équilibre | Chaque opération doit rester avec ses renouvellements. Il faut fusionner les anomalies et rétablir l’ordre. |
| Les deux | Une tâche est un couple (scénario, tranche d’opérations) | Cumule les règles de fusion |

**Proposition.** Commencer par scénario pour valider toute la chaîne, puis passer au couple
(scénario, tranche). Avec 7 scénarios et 8 tranches, on obtient 56 tâches pour quatre membres.
Couper simplement le portefeuille en deux ne profiterait qu’à deux membres.

```java
// Pseudo-Java. La tâche ne transporte que des références, chaque membre lit l’entrée lui-même.
record Morceau(String runId, String scenario, int debut, int fin) implements Serializable {}

BatchRun<Resultat> run = legio.executor().submitEach(morceaux, (ctx, m) -> calculerFlux(m));
```

### Ce qui se parallélise et ce qui reste central

```text
 lire l’entrée ─► découper ─► flux (scénario × tranche) ─► fusionner ─► indicateurs, états
   un membre                     tous les membres              un membre
```

Le gain est borné par la partie centrale. Si les flux représentent 70 % du temps, quatre membres
divisent au mieux la durée par 2,1, sans compter les transferts. **Mesurer cette part d’abord.**
Il faut aussi comparer avec plusieurs threads dans une seule JVM, bien plus simple à exploiter.

### Points à régler

- **Accès aux services de l’application.** Une tâche reçoit un `TaskContext`, qui ne donne pas accès
  aux objets de l’application hôte, comme un bean Spring. Il faut définir ce lien.
- **Volume des résultats.** Les flux détaillés peuvent être bien plus gros que l’entrée. Les écrire
  dans un stockage partagé et ne renvoyer que leur référence.
- **Fusion exacte.** Les compteurs d’avertissements et l’ordre des lignes doivent être ceux du calcul
  séquentiel. Les sommes en virgule flottante doivent suivre un ordre fixe.
- **Données sensibles.** Un portefeuille est confidentiel. Chiffrer et authentifier les échanges
  entre membres.

## Par où commencer

1. **Mesurer l’existant.** Sur 10 000 tâches de durées inégales et quatre membres, dont un ralenti,
   comparer `submit` en boucle et `Dataset` avec plusieurs valeurs de `n`.
2. **Prototyper** le lot, les erreurs par tâche, les paquets fixes et adaptatifs, l’annulation et la
   relance après la perte d’un membre. Tester les pannes dans le simulateur.
3. **Décider** avec les mesures. Continuer seulement si le prototype réduit nettement la durée
   totale ou simplifie clairement le code par rapport à `Dataset`.
4. **Ensuite, selon les usages**, ajouter priorité, nombre maximal de membres, expiration, suivi dans
   la console et survie au départ du soumetteur.

## Questions ouvertes

1. **Nouveau moteur ou façade ?** Peut-on construire les lots sur `Dataset`, en lui ajoutant les
   erreurs par élément et des paquets adaptatifs ?
2. **Quelle forme d’API ?** Des tâches hétérogènes avec `Batch.add`, une fonction appliquée à des
   entrées avec `submitEach`, ou les deux ?
3. **Où garder les résultats ?** Tout rendre au soumetteur est simple, mais doit tenir dans son tas.
   Faut-il aussi les livrer au fil de l’eau ou les écrire dans une map ?
4. **Comment partager le cluster ?** Que deviennent les autres calculs quand un lot occupe tous les
   emplacements de `LEGIO_TASK_CONCURRENCY` ? La priorité doit-elle s’appliquer sur chaque membre ?
5. **Faut-il tenir compte des données ?** Une tâche pourrait nommer une clé d’affinité pour
   s’exécuter près d’elle, au prix d’une répartition moins libre.
6. **Quel nom ?** « Lot » (`Batch`) évite la confusion avec `jobs()` et les jobs Dataset.
