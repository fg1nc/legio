# Ajouter un quatrième membre à 5 Go de données

Essai du 24 décembre 2026, pendant la 1.2.

## Reproduire

Depuis la racine du dépôt, sur un hôte disposant de 24 Gio pour le tas, d’espace
pour les journaux et de ports TCP sur la boucle locale, avec le JDK 25 et Bash.
Utiliser un dossier neuf par essai. La fermeture simultanée des quatre nœuds en fin
d’essai peut produire des avertissements de départ sans membre restant.

```bash
set -euo pipefail
./gradlew :legio-core:classes
mkdir -p build
out=$(mktemp -d "$PWD/build/rebalance.XXXXXX")
classes=legio-core/build/classes/java/main:legio-api/build/classes/java/main
javac -cp "$classes" -d "$out" scripts/performance/RebalanceProbe.java
for mode in disk heap
do
  java -Xmx24g -cp "${out}:${classes}:legio-core/build/resources/main" \
    io.fginc.legio.RebalanceProbe "$mode" 50000 "$out/$mode" | tee "$out/$mode.log"
done
```

Trois membres chargent 50 000 valeurs déterministes de 100 000 octets en lots de
32 avec `Consistency.ALL`. Les 5 Go représentent la charge utile initiale, hors
clés et sérialisation. Avec une copie de secours, les deux exemplaires représentent
10 Go. Seules certaines partitions changent de détenteur. Le volume sur le réseau
dépend aussi des échanges de synchronisation.

Le chronomètre part avant le démarrage du quatrième membre et s’arrête lorsque
les quatre membres sont prêts et s’accordent sur le placement, que la vue du
premier est complète, que la redondance est `SAFE` et que la liste des migrations
est vide. La sonde réessaie toutes les 100 ms. Elle vérifie immédiatement les
effectifs attendus pour chacune des 194 copies des 97 partitions. Après les cinq
secondes de mesure suivantes, elle revérifie les effectifs et compare chaque
valeur sérialisée avec celle régénérée depuis sa clé, sous le verrou local de la
partition. Ce contrôle direct évite une réparation par lecture distribuée.

## Résultats

Un passage par mode sur un Mac M4 Pro, 64 Gio, macOS 27.2.1, Temurin 25.0.5.1.
Les nœuds TCP partagent une JVM et un disque. La machine servait aussi à
d’autres travaux. Ces observations locales ne prédisent ni les délais
intermachines ni le débit en production. La persistance utilise `INTERVAL`.
La vérification porte sur les copies présentes après redistribution, sans
redémarrage ni coupure électrique.

| Mode | Démarrage → SAFE | Copies contrôlées | Valeurs vérifiées | Erreurs de lecture |
|---|---:|---:|---:|---:|
| Mémoire | 2,118 s | 194 | 100 000 | 0 |
| Disque | 4,728 s | 194 | 100 000 | 0 |

Les [effectifs par partition](redistribution-2026-12-24.csv) sont identiques dans les
deux essais. 71 partitions ont gardé leur primaire, y compris celles qui changent
de secours. Les 26 autres ont changé de primaire.

Une tâche par partition lit la même clé depuis le premier nœud, contrôle les octets
puis attend 100 ms. Après deux secondes de chauffe, les fenêtres couvrent cinq
secondes avant le démarrage du quatrième membre, la redistribution, puis cinq
secondes à partir du constat de `SAFE`. Les lectures sont classées par instant de
départ. Le p99 prend le rang supérieur des lectures réussies. Le plus long intervalle
sans succès utilise les fins de lecture, bornées à la fenêtre et calculées par
partition. Il inclut la pause de 100 ms. Une tâche bloquée lance moins de lectures.
Cet intervalle ne mesure donc pas une durée exacte de panne.

| Mode | Primaire | Phase | Lectures | p99 (ms) | Intervalle maximal sans succès (ms) |
|---|---|---|---:|---:|---:|
| Mémoire | Conservé | Avant | 3408 | 4,904 | 111,809 |
| Mémoire | Changé | Avant | 1248 | 5,135 | 111,036 |
| Mémoire | Conservé | Pendant | 1432 | 35,814 | 186,470 |
| Mémoire | Changé | Pendant | 142 | 1922,898 | 2013,052 |
| Mémoire | Conservé | Après | 3479 | 2,458 | 111,699 |
| Mémoire | Changé | Après | 1274 | 2,711 | 111,768 |
| Disque | Conservé | Avant | 3408 | 10,841 | 118,011 |
| Disque | Changé | Avant | 1248 | 11,417 | 118,580 |
| Disque | Conservé | Pendant | 2143 | 409,785 | 2074,276 |
| Disque | Changé | Pendant | 84 | 4521,861 | 4611,253 |
| Disque | Conservé | Après | 3408 | 37,897 | 140,105 |
| Disque | Changé | Après | 1248 | 37,870 | 139,958 |

Le p99 augmente même à primaire conservé. Avec persistance, certaines partitions
restent plus de deux secondes sans lecture terminée pendant l’ajout. Dans
`PartitionService`, un nouveau membre peut revenir avec des données persistantes.
Le primaire peut alors devoir resynchroniser sa copie avant de servir. Enlever
cette attente risquerait de masquer une version plus récente. Pour isoler son coût,
la prochaine mesure devra séparer le changement de secours du placement entièrement
stable et suivre les passages en `SYNCING`.

La dispersion entre essais compte aussi. Un premier passage exploratoire en
mémoire, avec un autre générateur de valeurs et sans comptage immédiat à `SAFE`,
avait donné 3,865 s et un p99 de 205,660 ms à primaire conservé pendant l’ajout.
Ces mesures justifient un suivi de latence. Elles ne suffisent pas à fixer un seuil
de régression ou à attribuer l’écart à la seule persistance.
