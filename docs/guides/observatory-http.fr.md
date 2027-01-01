[Guide de Legio](../README.fr.md) · [English](observatory-http.md)

<!-- À garder synchronisé avec observatory-http.md. -->

# Comparer les lectures et écritures Java et HTTP dans Observatory

Ouvrir l’**Accueil** du serveur ou de la console. Dans la liste au-dessus
de la courbe, choisir **Lectures** ou **Écritures**, puis le débit, les erreurs ou un percentile.
Conserver ce choix pour suivre la même série pendant un transfert. Les pointillés
marquent les événements observés, dont les changements de primaire. Survoler un
repère pour lire son heure ou consulter le **Journal**. Les transitions entre deux
relevés peuvent échapper à la console. Une coïncidence temporelle ne prouve pas
qu’un transfert a causé un ralentissement.

## Comparer les membres et les protocoles

Cliquer sur le lien **Java + HTTP, tout le cluster**, puis choisir **Java + HTTP**, **Java direct** ou **HTTP**,
puis **Tout le cluster** ou le membre qui a lancé les appels. Un membre lite peut
concentrer le trafic sans héberger une seule partition. Si les appels Java sont
rapides et que le p99 HTTP monte, comparer les serveurs d’entrée sur la même durée.

`GET /api/observatory/traffic` fournit aux opérateurs les trois séries (`all`,
`java`, `http`) dans `cluster` et dans chaque élément mesuré de `members`.
Toutes exposent `read` et `write` avec les champs du tableau ci-dessous.
Les requêtes passent par le transport du cluster, y compris vers des membres sans
interface web. Aucune adresse HTTP annoncée par un autre membre n’est suivie.

- La mesure entoure un appel à la map partitionnée sur le membre appelant.
  Elle inclut les contrôles de type, les tentatives internes et le réseau Legio,
  et exclut le transport HTTP et les refus avant l’appel. Une écriture HTTP qui
  vérifie puis remplace une valeur compte une seule fois dans `http`.
- Les lectures couvrent `get`, `getChecked`, `containsKey` et `getAll`. Les
  écritures couvrent les variantes de `put`, `set`, `putIfAbsent`, `replace`,
  `remove`, `delete`, `setTtl`, `evict`, `putTransient`, ainsi que `putAll`, `removeAll` et
  `loadAll(clés)`. Un appel natif par lot
  compte une fois, comme `removeAll` avec un prédicat. Les adaptateurs qui traitent un lot clé par clé et les
  opérations composées de `ConcurrentMap` comptent leurs appels élémentaires. Les scans, les processeurs d’entrée et les maps
  répliquées sont hors périmètre.
- La fenêtre couvre 30 tranches d’une seconde, tranche courante incluse.
  Le débit inclut les échecs. Chaque succès alimente un histogramme.
  Le cluster fusionne les effectifs par classe puis calcule le rang supérieur
  des p50, p95 et p99. Il affiche la borne haute de la classe, avec au plus
  3,125 % de surestimation pour les durées inférieures à 9 h. Une clé absente
  est un succès. Sans succès, les latences valent `null`.
- Vérifier **membres mesurés** avant toute comparaison. `covered` compte les
  réponses exploitables et `expected` les membres actifs ou suspects, y compris
  les membres lite. Un écart d’horloge de plus de cinq secondes rend le relevé
  inutilisable (`stale`). Les membres indisponibles, suspects ou remplacés
  restent hors du calcul (`missing`). Sans réponse exploitable, `cluster`
  vaut `null`. Les relevés des différents membres ne sont pas simultanés.
- Seul l’onglet ouvert conserve les séries consolidées de l’origine et du membre
  sélectionnés. Un changement de génération démarre une série distincte.
  Les interruptions de collecte laissent des trous dans la courbe.

Le coût est borné. Chaque membre alloue progressivement au plus 1,21 Mio de
compteurs de latence, sans stocker de clé ni de valeur. Un relevé par seconde
au maximum est calculée à la demande. Les onglets d’un même service partagent le
relevé pendant deux secondes à composition stable. Un relevé interroge au plus
64 membres en parallèle, par lots, avec un budget global d’attente de 1,2 s.
Si ce budget est épuisé, la collecte suivante commence par les membres restants.

## Série historique HTTP du service

Sur la page d’un serveur, **HTTP du service** conserve les mesures locales
utilisées par les alertes et l’historique.

Le serveur mesure les appels de map sur `/maps/<map>/<clé>` et
`/v1/maps/<map>/entries/<clé>`. `read` regroupe les GET. `write` regroupe les PUT
et DELETE. La source est le serveur qui reçoit la requête HTTP, même si le
primaire est distant. Cette série exclut les appels Java directs, les pings du réseau et les autres
routes HTTP. Elle est réservée au serveur.

L’API opérateur `GET /api/observatory` renvoie une fenêtre glissante de 30 secondes
par catégorie, par tranches de 100 ms. Le dénominateur reste de 30 secondes
pendant le démarrage. Aucun nom de map, clé ou contenu n’entre dans les mesures.

| Champ de `read` ou `write` | Unité | Interprétation |
| --- | --- | --- |
| `count`, `rate` | appels, op/s | Appels terminés, échecs compris. Le débit vaut `count / 30`. |
| `errors`, `errorRate` | échecs, err/s | Exceptions levées par la map. Une clé absente compte comme un appel réussi. Les refus avant l’appel sont exclus. |
| `samples` | appels | Au plus 1 024 derniers succès de la fenêtre, indépendamment du compteur de débit. |
| `p50Ms`, `p95Ms`, `p99Ms` | ms | Durée de l’appel de map, transport HTTP exclu. Rang arrondi au supérieur dans les succès triés. |

Sans succès, les percentiles valent `null` et la courbe s’interrompt. Sans trafic,
débit et erreurs valent zéro. Un relevé manquant crée un trou. La vue automatique
préfère le p99 de lecture, puis celui d’écriture, puis le tas JVM. Les anciens
champs `reads` et `p99Ms` correspondent à `read.samples` et `read.p99Ms`.

## Mesurer le coût

Avec le JDK 25, depuis la racine du dépôt, sur un hôte au repos, répéter cet essai
et conserver les CSV. Le dernier argument est la durée en secondes de chaque passe.

```bash
./gradlew :legio-server:installDist
cp="legio-server/build/install/legio-server/lib/*"
mkdir -p build/bench
javac -cp "$cp" -d build/bench scripts/performance/ObservatoryProbe.java
java -cp "build/bench:$cp" io.fginc.legio.server.ObservatoryProbe 30
```

La sonde utilise un seul nœud local, deux ports de boucle locale et 75 % de GET
pour 25 % de PUT sur une clé. Après échauffement, elle alterne la console
désactivée (`off`), la collecte sans visiteur (`closed`) et la collecte avec
lecture de `/info?shared=true`, `/api/observatory` et `/api/observatory/traffic` toutes les deux secondes (`open`), puis
inverse l’ordre. Le débit et le CPU par opération incluent ces lectures. Le p99
en microsecondes couvre uniquement les allers-retours HTTP de map, au plus le
dernier million. Le CPU inclut le client dans la même JVM. La sonde ne mesure
ni le rendu du navigateur ni l’ouverture d’une fiche distante.

## Préparer l’essai sur 5 Go

1. Préparer un cluster de trois membres, avec une copie, 50 000 valeurs de 100 000 octets et un
   quatrième membre à ajouter. Isoler les essais sur disque et en mémoire.
2. Appliquer le même trafic HTTP de fond sur le premier serveur à chaque passe.
   Utiliser une map dédiée et une cadence identique. Le chargement Java de la
   sonde de redistribution ne produit pas de mesures HTTP.
3. Stabiliser le trafic au moins 30 secondes avant l’ajout. Noter l’heure de
   l’ajout, des changements de primaire, du retour à `SAFE` sans migration,
   puis poursuivre pendant 30 secondes. Conserver les mesures côté client dans
   les trois modes. En mode ouvert, comparer aussi les séries HTTP du serveur.
4. Répéter en ordre inverse. Comparer les débits, les erreurs, les p99 côté
   client, le CPU et le temps de redistribution. Ne pas additionner les
   percentiles de plusieurs serveurs ni les compteurs des fenêtres qui se recouvrent.
