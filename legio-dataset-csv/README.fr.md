<!-- À garder synchronisé avec README.md. -->

# legio-dataset-csv

[English](README.md)

Source et destination CSV des datasets de Legio (module JPMS `io.fginc.legio.dataset.csv`). Dépendances
à l'exécution : `legio-core`, slf4j et [FastCSV](https://fastcsv.org) (100 Ko, sans dépendance), qui lit et écrit le format.

Installez ce connecteur sur le membre qui soumet le job et les
[exécuteurs Dataset](../legio-dataset/README.fr.md#placer-une-étape) qui lisent ou
écrivent du CSV. Le service Dataset y annonce `dataset.csv@1`.
Pour une URI `legio:`, ajoutez aussi [`legio-files`](../legio-files/README.fr.md)
et activez `service(LegioFiles.SERVICE)` sur ces membres.

Ajoutez [`legio-dataset-client`](../legio-dataset-client/README.fr.md) pour
soumettre depuis un membre sans moteur. Le connecteur seul n’installe pas
`legio-dataset`. Installez ce moteur explicitement sur les exécuteurs.

```java
Dataset<Row> sales = Datasets.on(legio)
        .read(CsvSource.of("legio:/data/sales").type("amount", CsvType.DOUBLE))
        .where(Filter.gt("amount", 100.0));
sales.write(CsvSink.to("/shared/out").overwriting());
```

- **Lecture.** Une partition par fichier `.csv` visible d'un répertoire (ou un seul fichier). UTF-8,
  RFC 4180 (guillemets, retours à la ligne dans un champ), BOM ignoré. Première ligne d'en-tête par
  défaut (`header(false)`, `columns(...)` sinon). Les colonnes sont du texte sauf `type(colonne,
  CsvType.INT | LONG | DOUBLE | DECIMAL | BOOLEAN | DATE)`, aussi sur un nom généré (`c0`, `c1`… sans
  en-tête, autant que de champs dans le premier enregistrement). Un champ vide vaut `null`, `""` la
  chaîne vide. Une ligne vide est sautée, sauf avec une seule colonne : c'est alors une ligne `null`,
  comme `CsvSink` l'écrit. Du texte après un guillemet fermant (`"a"b`) fait échouer la tâche. Tout `Filter` est accepté : chaque ligne est testée à la lecture.
- **Fichiers non maîtrisés.** Un enregistrement de plus de `maxRecordChars` caractères (16 Mi par
  défaut) fait échouer la tâche au lieu de grossir sans fin en mémoire ; un lien symbolique du
  répertoire n'est pas lu.
- **Écriture.** Un fichier `part-0000N.csv` par partition, puis `_SUCCESS`. Chaque partition est écrite
  dans un fichier caché propre à l'écriture, renommé sans remplacement : une seconde tentative ne
  l'écrase pas. Les fichiers prennent leur nom à la validation, une fois toutes les partitions écrites :
  une tâche attardée d'une écriture précédente ne glisse jamais son fichier dans la suivante. Un
  répertoire qui contient déjà une écriture est refusé, sauf `overwriting()`.
- **Remplacement.** Avec `overwriting()`, les fichiers précédents restent lisibles jusqu'à ce que toutes les nouvelles
  partitions soient écrites : un job qui échoue ou est annulé avant ne change rien. La validation retire ensuite les
  anciens fichiers, puis montre les nouveaux. Pendant ce court moment, il en manque et `_SUCCESS` est absent.
- **Export relancé.** `sales.write("ventes-2026-03-31", CsvSink.to(...))` se relance avec le même identifiant après
  un arrêt à n'importe quel moment, même entre deux renommages : les fichiers manquants sont ajoutés, et un
  export terminé ne change plus. `_SUCCESS` est un fichier texte qui nomme l'export affiché et les 1 000
  précédents : gardez-le tant que l'un d'eux peut être relancé.
  [Garantie exacte](../docs/reference/datasets.fr.md#relancer-un-export-après-un-arrêt).
- **Emplacement.** Chemin ou URI (`legio:`, `file:`) qui désigne les mêmes fichiers sur les membres qui y accèdent.
- **Gros fichiers.** Par défaut, une seule tâche lit chaque fichier. Avec `multiline(false)`, un fichier de plus de 64 Mio
  est lu en plusieurs parts, une par partition (`partBytes(...)` change cette taille). Aucun champ ne doit alors contenir
  de retour à la ligne : sinon le job échoue en le disant, quelle que soit la taille du fichier. Tant que la tâche qui le
  trouve n'a pas échoué, d'autres peuvent rendre des lignes fausses : ne gardez un résultat qu'une fois tout le fichier lu.

## Export vers un tableur

Pour remettre des données de tiers à un utilisateur de tableur, activez explicitement
`forSpreadsheet()` sur le sink. Le mode CSV ordinaire conserve les textes à l'identique, même
lorsqu'ils ressemblent à des formules. Les guillemets CSV seuls délimitent un champ et n'imposent
pas au tableur de le traiter comme du texte.

```java
sales.write(CsvSink.to("/shared/export").delimiter(';').forSpreadsheet());
```

L'option ajoute une apostrophe avant les en-têtes et les valeurs textuelles qui commencent par
`=`, `+`, `-` ou `@`, y compris leurs variantes pleine largeur, même après des espaces. Elle traite
aussi les caractères de contrôle et de format en tête de champ (tabulation, retour à la ligne, BOM…).
Ainsi la chaîne `"-42"` devient `'-42`, tandis que le nombre `-42` reste `-42`. Les nombres Java
usuels (types primitifs enveloppés, `BigDecimal` et `BigInteger`) conservent leur représentation.

Réservez ce mode à la présentation. L'apostrophe fait partie du fichier et `CsvSource` la conserve
à la relecture. Deux noms de colonnes distincts peuvent ainsi devenir identiques. Utilisez la même
version du connecteur sur les membres qui traitent le CSV et vérifiez le séparateur et l'interprétation des cellules
dans le tableur cible. Selon l'importateur ou après un réenregistrement, la protection peut être
perdue. Pour des données non fiables, importez les colonnes comme texte avec le calcul des formules
désactivé.
