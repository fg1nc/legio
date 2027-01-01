<!-- À garder synchronisé avec README.md. -->

# legio-dataset-parquet

[English](README.md)

Source et destination Parquet des datasets de Legio (module JPMS `io.fginc.legio.dataset.parquet`), avec
un lecteur et un écrivain maison : aucune bibliothèque Parquet, Thrift, Hadoop ni Snappy.
Dépendances à l'exécution : `legio-core` et slf4j.

Installez ce connecteur sur le membre qui soumet le job et les
[exécuteurs Dataset](../legio-dataset/README.fr.md#placer-une-étape) qui lisent ou
écrivent du Parquet. Le service Dataset y annonce `dataset.parquet@1`.
Pour une URI `legio:`, ajoutez aussi [`legio-files`](../legio-files/README.fr.md)
et activez `service(LegioFiles.SERVICE)` sur ces membres.

Ajoutez [`legio-dataset-client`](../legio-dataset-client/README.fr.md) pour
soumettre depuis un membre sans moteur. Le connecteur seul n’installe pas
`legio-dataset`. Installez ce moteur explicitement sur les exécuteurs.

```java
ParquetSchema schema = ParquetSchema.of(
        ParquetSchema.required("id", ParquetType.INT64),
        ParquetSchema.optional("city", ParquetType.STRING),
        ParquetSchema.required("sold", ParquetType.DATE),
        ParquetSchema.optionalDecimal("amount", 18, 2));
sales.write(ParquetSink.to("legio:/data/sales", schema).codec(ParquetCodec.GZIP));

long n = Datasets.on(legio)
        .read(ParquetSource.of("legio:/data/sales"))
        .where(Filter.ge("id", 18_000L))        // row groups écartés par leurs min/max
        .count();
```

- **Format.** Colonnes plates `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY` (texte UTF-8
  ou binaire), requises ou nullables. Pages de données v1 et v2 en lecture (v1 en écriture),
  encodages `PLAIN`, dictionnaire (`PLAIN_DICTIONARY`, `RLE_DICTIONARY`) et `RLE` (booléens), niveaux
  de définition RLE/bit-packing. Codecs : aucun, Snappy (implémentation maison), gzip (JDK). Pied de
  fichier en Thrift compact (implémentation maison).
- **Dates et décimaux, en lecture.** Une colonne `DATE` donne des `LocalDate`. Une colonne `DECIMAL` (`INT32`, `INT64`,
  `BYTE_ARRAY` ou `FIXED_LEN_BYTE_ARRAY`, 1 000 chiffres au plus) donne des `BigDecimal` à l'échelle de la colonne. Les
  filtres comparent ces valeurs : `Filter.lt("sold", LocalDate.of(2026, 1, 1))`. `ParquetSchema.Column` donne
  `precision` et `scale`. Les statistiques écartent des row groups, sauf celles des décimaux en octets : certains
  écrivains les ordonnent mal ou les tronquent.
- **Dates et décimaux, en écriture.** `ParquetSchema.optionalDecimal("amount", 18, 2)` déclare un `DECIMAL(18, 2)`, de
  1 000 chiffres au plus. Il est écrit en `INT32` jusqu'à 9 chiffres, en `INT64` jusqu'à 18, puis en
  `FIXED_LEN_BYTE_ARRAY` de la plus petite taille possible. Une colonne accepte un `BigDecimal`, un `BigInteger` ou un
  entier Java, une date un `LocalDate`. **Rien n'est arrondi** : une valeur qui a trop de chiffres, ou des décimales non
  nulles au-delà de l'échelle, fait échouer l'écriture avec le nom de la colonne, comme une date hors de la plage du
  format (années −5 877 641 à 5 881 580). Pour arrondir, appelez `setScale` avant d'écrire. Copier un fichier avec son
  propre schéma garde types et valeurs ; seul le type physique d'un décimal peut changer.
- **Écriture.** `ParquetWriter` regroupe les lignes en row groups (50 000 par défaut, `rowGroupRows`)
  et pages de 10 000 lignes ; une colonne aux valeurs répétées passe en dictionnaire. Chaque colonne
  porte ses statistiques (min, max, nombre de `null`). `ParquetSink` écrit un fichier
  `part-0000N.parquet` par partition, une seule fois (fichier caché propre à l'écriture, renommé sans
  remplacement), qui prend son nom à la validation, puis `_SUCCESS` : une tâche attardée d'une
  écriture précédente ne glisse jamais son fichier dans la suivante. Avec `overwriting()`, les fichiers précédents
  restent jusqu'à ce que tous les nouveaux soient écrits, comme en [CSV](../legio-dataset-csv/README.fr.md).
- **Export relancé.** `sales.write("ventes-2026-03-31", ParquetSink.to(...))` se relance avec le même identifiant après
  un arrêt à n'importe quel moment, comme en [CSV](../legio-dataset-csv/README.fr.md).
  [Garantie exacte](../docs/reference/datasets.fr.md#relancer-un-export-après-un-arrêt).
- **Lecture.** `ParquetSource` : une partition par fichier, ou par row group avec `byRowGroup()`.
  Tout `Filter` est accepté : les row groups que les statistiques excluent ne sont pas lus, les
  lignes des autres sont testées. `Filter.isNull` et `isNotNull` utilisent le nombre de `null`. Une borne de texte
  coupée au milieu d'un caractère est ignorée. Pour les colonnes flottantes, les bornes peuvent omettre
  les valeurs `NaN`. Le lecteur conserve donc le groupe si un `NaN` peut satisfaire le filtre.
  Si une borne vaut elle-même `NaN`, le lecteur ignore les bornes de cette colonne pour le
  groupe concerné. Cela peut imposer de lire davantage de pages afin de conserver les lignes valides.
  `columns("id", "amount")` ne garde que ces colonnes, dans cet
  ordre : les autres ne sont pas lues du fichier, sauf celles qu'un filtre lit (décodées pour le
  test, puis retirées). Une liste vide rend des lignes vides, comptées dans la plus petite colonne. Les lignes sont décodées page par page, à mesure qu'elles sont lues : chaque
  colonne lue tient une page décodée et son dictionnaire, quelle que soit la taille du row group.
  `ParquetFile` lit un fichier hors dataset (`mightMatch`, `rows(filtre)`,
  `rows(colonnes, filtre)`, `rows(rowGroup, colonnes, filtre)`).
- **Fichiers non maîtrisés.** Chaque taille ou nombre lu dans le fichier est vérifié avant
  l'allocation : contre la taille du fichier, contre ce que les octets compressés peuvent donner
  (Snappy 64 octets pour 3, deflate 1032 pour 1), et contre `ParquetLimits` (valeurs décodées tenues
  à la fois, `null` compris, toutes colonnes ensemble : la page et le dictionnaire de chaque colonne ;
  octets d'une page décompressée). Deux colonnes ne peuvent pas partager les mêmes octets du fichier.
  Par défaut (`ParquetLimits.DEFAULT`), les plafonds suivent le tas du membre qui lit :
  `maxMemory / 256` valeurs, `maxMemory / 8` octets par page (256 Mio au plus). Le pied Thrift est lu
  sur 64 niveaux d'imbrication au plus. Un fichier
  malformé, qui annonce plus qu'il ne contient, ou au-delà des plafonds, échoue avec une
  `ParquetFormatException` : sa tâche et le job échouent, le membre continue. Pour de grosses pages ou beaucoup de
  colonnes : `ParquetSource.of(...).limits(new ParquetLimits(valeurs, octets))`.
- **Colonnes imbriquées.** Une liste, une map, une structure ou une colonne répétée est absente du schéma et des lignes,
  et les autres colonnes se lisent. `ParquetFile.unreadColumns()` les nomme. En demander une, dans `columns(...)` ou
  dans un filtre, échoue. Un fichier qui n'a que de telles colonnes est refusé.
- **Limites.** Pas d'encodages
  delta, codecs LZ4, Zstd, Brotli, LZO, chiffrement, index de pages, filtres de Bloom. Les annotations
  logiques autres que le texte, les dates et les décimaux (heures, horodatages) sont ignorées : la colonne est lue dans
  son type physique. Une colonne `INT96` ou `FIXED_LEN_BYTE_ARRAY` autre qu'un décimal est lue en `byte[]`. En particulier, `UINT_32` et `UINT_64` sont lus et filtrés comme des
  `Integer` et des `Long` signés. Ainsi, `4 294 967 295` en `UINT_32` donne `-1`. Quand les bornes
  non signées d'un groupe franchissent le bit de signe, le lecteur teste les lignes de ce groupe
  sans utiliser ces bornes pour l'écarter. `ParquetFile.annotation(colonne)` donne le type ignoré. Les valeurs décodées sont des objets (`Long`, `Double`…), pas des tableaux de
  primitifs.
