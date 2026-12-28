# Coût de l’anti-entropie sur trois membres

Mesure du 24 décembre 2026, pendant la 1.2. La charge d’allocations augmente d’environ **7 Mio/s sans écritures** et de
**13 Mio/s avec écritures** quand les trois membres comparent leurs copies
quatre fois par seconde. Aucun ralentissement reproductible du p99 des lectures
ne ressort de ces fenêtres. Le rythme est volontairement accéléré pour
la mesure. Par défaut, Legio
déclenche la comparaison toutes les 30 secondes.

## Résultats

Chaque cellule donne les deux passages dans l’ordre chronologique. Les
[mesures par fenêtre](anti-entropy-2026-12-24.csv) incluent les échantillons JFR
et la chauffe, exclue du tableau.

| Écritures/s | Tours | CPU du processus (% d’un cœur) | Allocations (Mio/s) | p99 GET (ms) |
|---:|---:|---:|---:|---:|
| 0 | 0 | 11,76 / 7,98 | 3,02 / 2,98 | 0,300 / 0,277 |
| 0 | 30 | 14,14 / 11,27 | 10,11 / 9,88 | 0,296 / 0,279 |
| 100 | 0 | 11,02 / 11,73 | 4,99 / 4,97 | 0,343 / 0,340 |
| 100 | 30 | 15,78 / 16,26 | 18,62 / 17,97 | 0,290 / 0,280 |

Sur les deux fenêtres avec écritures et comparaisons, 394 des 552 échantillons
d’allocation JFR passent par `TrackedStore` ou `AntiEntropy`. La première fenêtre
montre notamment des `EntryVersion` lors du parcours des versions et des tableaux
d’octets lors de la construction de l’arbre. Les compteurs `related_cpu` et
`related_alloc` dénombrent des piles échantillonnées contenant l’une de ces
classes, y compris les accès ordinaires au magasin. Ils ne mesurent ni un nombre
d’octets ni un temps attribuable exclusivement à la réparation. Les totaux CPU
et allocations proviennent des compteurs de la JVM sur la fenêtre entière.

Conserver la vérification tournante qui détecte des écarts en dehors du suivi
des écritures. Pour tester une réduction des allocations, commencer par le
parcours des versions et contrôler que le coût ne se déplace pas vers les
écritures. Ces deux passages locaux ne permettent pas d’inférer un gain de
latence ni de dimensionner un déploiement.

## Reproduire

Mac M4 Pro, 64 Gio, macOS 27.2.1, Temurin 25.0.5.1, trois membres TCP sur
boucle locale dans une JVM. 31 partitions, une copie de secours, 20 000 valeurs de
1 024 octets chargées avec `ALL`. La sonde désactive le minuteur et appelle
directement `AntiEntropy.repair()` sur chaque membre, séquentiellement, dans un
fil dédié. Cet accès par réflexion dépend de la révision du cœur.

Chaque fenêtre vise 7,5 s et rejoue les mêmes 3 000 GET à 400 lectures/s. Au
repos, seules les lectures de mesure continuent. Sous écritures, chaque quatrième
lecture est suivie d’un SET. Après chauffe, chaque charge passe successivement
sans, avec, avec puis sans comparaison. Les 30 tours par membre couvrent trois
cycles de dix tours de vérification complète tournante. La sonde vérifie la
redondance et le nombre de membres en fin de fenêtre.

Depuis la racine du dépôt sous Bash, avec un JDK 25 disposant de Flight Recorder.

```bash
set -euo pipefail
./gradlew :legio-core:classes
mkdir -p build
out=$(mktemp -d "$PWD/build/anti-entropy.XXXXXX")
classes=legio-core/build/classes/java/main:legio-api/build/classes/java/main
javac -cp "$classes" -d "$out" scripts/performance/AntiEntropyProbe.java
java -Xmx3g -cp "$out:$classes:legio-core/build/resources/main" \
  io.fginc.legio.AntiEntropyProbe "$out/profile" | tee "$out/profile.csv"
jfr print --events jdk.ObjectAllocationSample --stack-depth 26 "$out/profile/writes-on-1.jfr"
```

Conserver les enregistrements JFR localement. Le CSV agrégé suffit pour comparer
les fenêtres sans publier les informations de la machine.
