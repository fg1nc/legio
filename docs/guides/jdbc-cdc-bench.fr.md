<!-- À garder synchronisé avec jdbc-cdc-bench.md. -->

# Écritures JDBC et capture CDC sur trois JVM

[English](jdbc-cdc-bench.md)

Depuis la racine du dépôt, avec un JDK 25, lancez séparément les trois scénarios.
Le [programme](../../legio-bench/src/jdbcCdc/java/io/fginc/legio/bench/JdbcCdc.java) crée un cluster éphémère
sur la boucle locale et arrête ses membres à la fin de chaque commande.

```sh
./gradlew --console=plain :legio-bench:jdbcCdc
./gradlew --console=plain :legio-bench:jdbcCdc --args='200 6 compare'
./gradlew --console=plain :legio-bench:jdbcCdc --args='failover'
```

## Débit et délai de livraison

Les trois membres de données ont 13 partitions et une copie de secours. La première JVM
exécute le client JDBC et le lecteur CDC. Les horodatages utilisent donc la même horloge
monotone. La deuxième JVM héberge la passerelle JDBC, la troisième la capture automatique.
Le banc compare deux tables Legio de même schéma, avec les mêmes clés. Seule la seconde
est capturée. Le coût inclut le lecteur concurrent et ses acquittements répliqués.

Une même connexion envoie des `INSERT` préparés, un à un puis par lots de 20. Après
40 lignes de chauffe par variante, quatre tours de 200 lignes alternent l’ordre des
tables. Pour modifier ces deux paramètres, ajoutez par exemple `--args='400 6'`.
Le programme vérifie les comptes JDBC, les clés et valeurs des événements, les doublons
et le rattrapage des 13 partitions. Pour une charge élevée, le journal borné à 512
enregistrements par partition peut expirer. Le test signale alors un échec.

## Lecture groupée

Le mode `compare` alterne deux lecteurs sur **la même table capturée**. Le lecteur
`single` consulte les partitions une à une. Le lecteur `grouped` regroupe les lectures
des positions et des images par propriétaire. Les acquittements restent individuels.
Voici les médianes de [six tours de 200 lignes](../../legio-bench/jdbc-cdc-readers-011.csv).

| Lignes par appel | Lecteur | Lignes/s | CDC p50 (ms) | CDC p95 (ms) | Rattrapage final (ms) |
| ---: | :--- | ---: | ---: | ---: | ---: |
| 1 | single | 178,56 | 9,02 | 22,38 | 5,69 |
| 1 | grouped | 174,29 | 6,91 | 16,12 | 3,78 |
| 20 | single | 403,31 | 33,67 | 62,15 | 8,90 |
| 20 | grouped | 362,08 | 31,78 | 63,26 | 5,22 |

Les 4 960 lignes ont été vérifiées, sans retard résiduel. Le groupement réduit le
délai médian de livraison et le temps de rattrapage. Le débit d’écriture diminue
dans cet essai, de 2 % en unitaire et de 10 % par lots. Le p95 par lots augmente
légèrement. Le lecteur groupé reste facultatif.

La commande sans argument compare désormais une table sans capture et une table
avec lecteur groupé. Sur [quatre tours](../../legio-bench/jdbc-cdc-grouped-011.csv), le débit médian
passe de 130,82 à 120,66 lignes/s en unitaire et de 380,72 à 343,22 par lots.
Le banc a vérifié 1 680 lignes par table et un retard nul. La charge de l’hôte
varie entre exécutions. Comparez les variantes au sein de chaque essai.

## Référence avant le lecteur groupé (f6a826f)

Linux, OpenJDK 25.0.5, quatre processeurs partagés, deux processeurs visibles et 512 Mio
de tas maximal par JVM. Les chiffres ci-dessous sont les médianes des quatre mesures de
chaque colonne du [fichier CSV](../../legio-bench/jdbc-cdc-011.csv). La chauffe est exclue.

| Lignes par appel | Capture et lecteur | Lignes/s | Appel p50 (ms) | Appel p95 (ms) | CDC p50 (ms) | CDC p95 (ms) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | Sans | 84,0 | 9,8 | 23,7 | — | — |
| 1 | Avec | 63,9 | 15,1 | 34,4 | 41,1 | 102,5 |
| 20 | Sans | 263,0 | 67,3 | 145,9 | — | — |
| 20 | Avec | 140,2 | 124,0 | 267,8 | 90,2 | 214,3 |

- **Débit** en lignes par seconde, préparation des paramètres comprise, jusqu’au retour
  du dernier appel JDBC. Le rattrapage final est mesuré séparément dans `drain_ms`.
- **Appel** en ms pour un `executeUpdate` ou un `executeBatch` entier. Chaque tour ne
  contient que dix lots, donc le p95 par lot correspond au maximum du tour.
- **CDC** en ms entre le début de l’appel et l’arrivée de chaque ligne dans la fonction
  de traitement. Une ligne peut arriver avant le retour de son lot. Ce délai inclut
  la lecture séquentielle des partitions et exclut l’acquittement final du lecteur.

Avec la capture, les lots offrent ici 2,2 fois le débit des appels unitaires. En contrepartie,
le délai médian de livraison passe de 41 à 90 ms. Par rapport à la table sans capture,
les lots perdent 47 % de débit médian. La baisse se retrouve dans les quatre tours.
Pour les appels unitaires, la médiane baisse de 24 % mais le sens de l’écart change selon
le tour. Ce petit échantillon ne permet donc pas d’établir un surcoût unitaire stable.

Les deux tables contiennent chacune 1 680 lignes, chauffe comprise.
Les 13 curseurs ont rejoint la fin de leur journal. Les JVM partagent le matériel,
la boucle locale et un seul producteur. Refaire la mesure avec les tailles de lignes,
la concurrence et le réseau du déploiement visé.

## Perte du primaire et du collecteur

Le scénario `failover` choisit une clé dont le primaire est la JVM chargée de la
capture. Il vérifie une insertion puis arrête de force cette JVM. Le chronomètre
va de la demande d’arrêt à la reconstruction de la ligne sur le même abonnement,
après `RESET`, `UPSERT` et `READY`. La connexion JDBC reste ouverte sur la passerelle.
Le test exige ensuite que le lecteur observe la mise à jour et la suppression.

Deux essais ont donné 3 725 ms (partition 11) et 3 548 ms (partition 6).
Le premier précédait l’intégration de la nouvelle file, le second l’incluait. Le temps comprend la détection du départ et la reconstruction d’une
image d’une ligne. Ce test ne chiffre ni la reprise d’une grande table, ni le sort
d’une écriture en vol. [La reprise](../../legio-stream-client/README.fr.md#reprendre-la-capture-sur-un-autre-membre)
restaure l’état courant. Plusieurs modifications intermédiaires peuvent se confondre.

Avec le lecteur groupé, un nouvel essai a donné 1 064 ms (partition 6).
Le même abonnement a reçu la reconstruction puis la mise à jour et la suppression.
