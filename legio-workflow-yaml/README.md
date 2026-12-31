# legio-workflow-yaml

Ce module lit un workflow décrit dans un fichier YAML, sans code Java. Le fichier enchaîne des étapes toutes faites :
lire un CSV, filtrer, totaliser, écrire. Le cluster mène ensuite le workflow comme un autre, avec les mêmes reprises.

Pour l’essayer pas à pas, voir [Décrire un workflow dans un fichier](../docs/guides/workflow-files.fr.md). Le format est
en première version et peut encore changer.

## Installer

Ajoutez `io.fginc.legio:legio-workflow-yaml` à la même version que Legio, sur le membre qui soumet et sur tous ceux qui
calculent. Il apporte [`legio-workflow`](../legio-workflow/README.md), `legio-dataset-csv` et SnakeYAML Engine
(300 Ko, sans autre dépendance). Les membres se configurent comme pour
[tout workflow](../legio-workflow/README.md#exécuter-un-workflow).

Donnez à chaque membre le répertoire des fichiers :

| Réglage | Valeur |
| --- | --- |
| Variable `LEGIO_WORKFLOW_FILES` | Un répertoire partagé, avec les mêmes fichiers pour tous les membres, ou une URI `legio:` |
| Propriété système `legio.workflow.files` | La même chose. Elle passe avant la variable |

Un fichier ne peut ni lire ni écrire hors de ce répertoire : les chemins absolus, `..` et les liens qui en sortent sont
refusés.

## Vérifier et soumettre

```java
var file = WorkflowFile.read(Path.of("ventes.yaml"));
file.check(Map.of("day", "2026-12-31"));      // sans cluster

var workflow = file.workflow(DurableBatches.on(node, "objects"), Map.of("day", "2026-12-31"));
Workflows.on(node, "objects").submit(workflow);
```

`check` contrôle les étapes, leurs réglages, les colonnes, les formules et les valeurs. Une `WorkflowFileException`
donne en une fois tout ce qui est à corriger, par `problems()` : la ligne, l’étape et la cause. Une étape qui lit une
étape fausse n’est pas contrôlée.

```
line 20, step 'grosses': in 'montnat > ${seuil}', unknown column 'montnat': did you mean 'montant'?
```

Le même fichier avec les mêmes valeurs donne le même workflow, quel que soit le membre qui le soumet.

## Le fichier

| Clé | Contenu |
| --- | --- |
| `format` | `1` |
| `workflow` | L’identifiant de l’exécution : 1 à 100 lettres sans accent, chiffres, `_` ou `-` |
| `parameters` | Facultatif. `nom: type`, ou `nom: { type: …, default: … }` |
| `steps` | Les étapes, par nom : 1 à 64 lettres sans accent, chiffres, `_` ou `-`. L’ordre n’a pas d’importance |

`${nom}` reprend la valeur d’un paramètre dans l’identifiant, dans un chemin et dans une liste. Dans une formule, il
garde son type : une valeur ne peut pas changer la formule qui l’entoure.

Les types sont `string`, `long` (ou `int`, le même type sur 64 bits), `double`, `decimal`, `boolean` et `date`
(`2026-12-31`). Une valeur peut toujours être nulle.

Chaque étape a un `type`. Toutes sauf les lecteurs ont un `from`, le nom de l’étape lue. Une clé inconnue, une clé
donnée deux fois, un alias YAML et une étape dont personne n’utilise les lignes sont refusés. Un fichier JSON de même
structure est accepté.

### CsvReader

| Réglage | Sens |
| --- | --- |
| `path` | Un fichier, ou un répertoire dont tous les `.csv` sont lus |
| `columns` | Les colonnes à lire et leur type. Les autres sont ignorées |
| `delimiter` | `,` par défaut |
| `header` | `true` par défaut. Avec `false`, `columns` donne toutes les colonnes du fichier, dans l’ordre |

Un champ vide est nul. Une valeur qui n’a pas le bon type fait échouer l’étape, avec le fichier et la ligne.

### RowFilter

`filter` est une condition. L’étape a deux sorties, à nommer dans `from` : `grosses.filter_on` donne les lignes où la
condition est vraie, `grosses.filter_off` toutes les autres, y compris celles où une valeur nulle empêche de répondre.

### Aggregate

| Réglage | Sens |
| --- | --- |
| `groupBy` | Les colonnes qui forment un groupe, au moins une. Les valeurs nulles font un groupe |
| `agg` | Une ligne par colonne calculée : `montant: sum`, ou `total: { column: montant, aggregate: sum }` pour choisir son nom |

Les calculs sont `sum`, `min`, `max`, `mean` et `count`. Ils ignorent les valeurs nulles. Un groupe sans autre valeur
donne nul, et 0 pour `count`. La moyenne d’une colonne `decimal` a quatre décimales de plus que ses valeurs.

### CsvWriter

| Réglage | Sens |
| --- | --- |
| `folder` | Le répertoire à écrire. Il reçoit `part-00000.csv`, puis `_SUCCESS` une fois complet |
| `overwrite` | `false` par défaut : un répertoire qui contient déjà un résultat est refusé |
| `delimiter`, `header` | Comme pour `CsvReader` |

L’ordre des lignes n’est pas garanti.

## Formules

Une formule s’écrit comme en SQL.

| | |
| --- | --- |
| Comparer | `=`, `<>` ou `!=`, `<`, `<=`, `>`, `>=`, `between … and …`, `in (…)`, `like` avec `%` et `_` |
| Combiner | `and`, `or`, `not`, parenthèses |
| Calculer | `+`, `-`, `*`, `/`, `%` |
| Valeur nulle | `is null`, `is not null` |
| Texte | `'Lyon'`, et `''` pour une apostrophe |
| Colonne au nom inhabituel | Entre accents graves : `` `prix unitaire` `` |

Une comparaison avec une valeur nulle ne répond ni vrai ni faux. Un dépassement ou une division par zéro fait échouer
l’étape. Un texte comparé à une date est lu comme une date. Aucune fonction n’est encore disponible.

Mettez la formule entre guillemets quand elle contient une virgule dans une étape écrite sur une ligne :
`{ type: RowFilter, from: ventes, filter: "ville in ('Lyon', 'Lille')" }`.

## Ce que le cluster exécute

Une étape du fichier n’est pas toujours une étape du workflow. Un lecteur et un filtre sont calculés au passage, avec
l’étape qui suit. Le cluster ne garde sur disque que ce qui le mérite : un total, et des lignes lues par plusieurs
étapes. Le suivi montre donc `par-ville` et `sortie`, pas `ventes` ni `grosses`.

Les classes des étapes viennent des membres. Un workflow en cours se termine avec la version de Legio qui l’a commencé.
