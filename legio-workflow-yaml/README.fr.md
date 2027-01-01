<!-- À garder synchronisé avec README.md. -->

# legio-workflow-yaml

[English](README.md)

Ce module lit un workflow décrit dans un fichier YAML, sans code Java. Le fichier enchaîne des étapes toutes faites :
lire du CSV, du Parquet, une base ou une map, préparer les colonnes, contrôler, filtrer, croiser, totaliser, écrire. Le
cluster mène ensuite le workflow comme un autre, avec les mêmes reprises.

Pour l’essayer pas à pas, voir [Décrire un workflow dans un fichier](../docs/guides/workflow-files.fr.md). Le format est
en première version et peut encore changer.

## Installer

Ajoutez `io.fginc.legio:legio-workflow-yaml` à la même version que Legio, sur le membre qui soumet et sur tous ceux qui
calculent. Un `legio-server` le contient déjà. Il apporte [`legio-workflow`](../legio-workflow/README.fr.md), `legio-dataset-csv`, `legio-dataset-parquet`,
`legio-dataset-jdbc` et SnakeYAML Engine (300 Ko, sans autre dépendance). Les membres se configurent comme pour [tout
workflow](../legio-workflow/README.fr.md#exécuter-un-workflow).

Donnez à chaque membre le répertoire des fichiers :

| Réglage | Valeur |
| --- | --- |
| Variable `LEGIO_WORKFLOW_FILES` | Un répertoire partagé, avec les mêmes fichiers pour tous les membres, ou une URI `legio:` |
| Propriété système `legio.workflow.files` | La même chose. Elle passe avant la variable |

Un fichier ne peut ni lire ni écrire hors de ce répertoire : les chemins absolus, `..` et les liens qui en sortent sont
refusés.

### Donner accès à une base

Un fichier nomme une base, comme `ventes`. Il ne contient jamais d’adresse ni de mot de passe. Chaque membre les reçoit
par son environnement, avec le pilote JDBC de la base dans ses bibliothèques :

| Variable | Valeur |
| --- | --- |
| `LEGIO_WORKFLOW_DATABASE_VENTES_URL` | L’URL JDBC, sans mot de passe. Donnez-lui un délai de connexion |
| `LEGIO_WORKFLOW_DATABASE_VENTES_USER` | Facultatif. Le compte |
| `LEGIO_WORKFLOW_DATABASE_VENTES_PASSWORD` | Facultatif. Son mot de passe |

Les propriétés système `legio.workflow.database.ventes.url` et `….user` passent avant les variables. Un nom a 1 à 40
minuscules, chiffres ou `_`, et commence par une lettre.

**Qui soumet un fichier peut lire et remplir toutes les tables ouvertes à ce compte.** Prenez un compte limité aux
tables utiles.

### Protéger les maps

**Qui soumet un fichier peut lire et modifier toutes les maps de l’application**, sauf les maps chiffrées, que les
membres ne peuvent ni lire ni remplir. Les maps internes de Legio et celles des objets figés sont refusées.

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

`workflow` copie aussi les maps lues par le fichier. Une map vide, inconnue, chiffrée ou modifiée pendant la copie donne
une `WorkflowFileException`.

### Par la ligne de commande et par HTTP

Un `legio-server` reçoit aussi un fichier de l’extérieur. Il lui faut `LEGIO_CP_VOTERS`, `LEGIO_WORKFLOW_FILES` et des
maps `durable-objects*` persistantes, comme pour un [lot durable](../legio-batch/README.fr.md#lancer-sans-application-java).
Le [guide](../docs/guides/workflow-files.fr.md#7-le-lancer-sur-votre-cluster) donne un exemple complet.

| CLI | HTTP |
| --- | --- |
| `legio workflow check ventes.yaml day=2026-12-31` | `POST /workflows/check` |
| `legio workflow submit ventes.yaml day=2026-12-31` | `POST /workflows/submit` |
| `legio workflow status ventes-2026-12-31` | `GET /workflows/status?id=ventes-2026-12-31` |

```sh
curl -H "Authorization: Bearer $LEGIO_TOKEN" "$LEGIO_SERVER/workflows/submit" \
  --data-urlencode file@ventes.yaml --data-urlencode param.day=2026-12-31
```

Le formulaire contient le texte du fichier dans `file` et un `param.<nom>` par valeur, 1 Mio au plus. Ajoutez
`?format=text` pour une réponse à lire plutôt que du JSON.

| Réponse | Cause |
| --- | --- |
| 400 | Le fichier ou une valeur est à corriger : `problems` donne la ligne, l’étape et le message de chaque faute |
| 403 | Ni jeton opérateur, ni [droit `workflow`](../docs/reference/security.fr.md#sécurité) |
| 404 | `status` : aucun workflow de cet identifiant |
| 409 | L’identifiant désigne déjà un autre workflow. Changez un paramètre qui entre dans `workflow` |
| 503 | Votant absent, map non persistante ou réglage manquant, nommé dans la réponse |
| 504 | Issue inconnue. Renvoyez la même demande |

`check` ne regarde ni les fichiers, ni les bases, ni les maps. Un fichier de données absent apparaît à l’exécution, dans
`status`. Une map impossible à copier est refusée par `submit`, avec un code 400.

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

Chaque étape a un `type`. Toutes sauf les lecteurs ont un `from`, le nom de l’étape lue. `Join`, `Lookup` et `Union` en
lisent plusieurs. Une clé inconnue, une clé
donnée deux fois, un alias YAML et une étape dont personne n’utilise les lignes sont refusés. Un fichier JSON de même
structure est accepté.

### CsvReader

| Réglage | Sens |
| --- | --- |
| `path` | Un fichier, ou un répertoire dont tous les `.csv` sont lus |
| `columns` | Les colonnes à lire et leur type. Les autres sont ignorées |
| `delimiter` | `,` par défaut |
| `header` | `true` par défaut. Avec `false`, `columns` donne toutes les colonnes du fichier, dans l’ordre |
| `multiline` | `false` par défaut. Mettez `true` si un champ entre guillemets contient un retour à la ligne |

Un fichier de plus de 64 Mio est lu en plusieurs parts par plusieurs membres. Avec `multiline: true`, un seul membre lit
chaque fichier. Sans ce réglage, un retour à la ligne dans un champ fait échouer l’étape, quelle que soit la taille du
fichier.

Un champ vide est nul. Une valeur qui n’a pas le bon type fait échouer l’étape, avec le fichier et la ligne.

### ParquetReader

| Réglage | Sens |
| --- | --- |
| `path` | Un fichier, ou un répertoire dont tous les `.parquet` sont lus |
| `columns` | Les colonnes à lire et leur type. Les autres ne sont pas lues du fichier |

Le type donné doit être celui du fichier : `long` pour un entier, `double` pour un nombre à virgule flottante. Un entier
se lit aussi en `decimal`. Pour un autre type, ajoutez un `Cast`.

Les heures, les horodatages, les entiers non signés, les octets, les listes et les structures ne se lisent pas encore :
l’étape échoue et nomme la colonne.

### JdbcReader

| Réglage | Sens |
| --- | --- |
| `database` | Le nom de la [base](#donner-accès-à-une-base) |
| `table` | Une table ou une vue, avec son schéma si besoin : `compta.commandes` |
| `columns` | Les colonnes à lire et leur type. Les autres ne sont pas demandées à la base |
| `ranges` | Facultatif. Partage la lecture entre plusieurs tâches |

`ranges: { column: id, from: 0, to: 1000000, parts: 16 }` coupe les valeurs d’une colonne de nombres entiers en 16 parts
lues en même temps. Les lignes hors de ces bornes sont lues aussi.

Un nombre entier se lit en `long` ou en `decimal`, un `NUMERIC` en `decimal`, ou en `long` s’il n’a rien après la
virgule. Les heures et les horodatages ne se lisent pas encore. Pour choisir des lignes dans la base, créez une vue : un
`RowFilter` s’applique après la lecture.

Si la base ne répond pas pendant la lecture, l’étape échoue.

### MapReader

Lit les valeurs d’une map du cluster. Ces valeurs sont des `Row`, comme pour [`legio-sql`](../legio-sql/README.fr.md).

| Réglage | Sens |
| --- | --- |
| `map` | Le nom de la map |
| `columns` | Les colonnes à lire et leur type. Les autres sont ignorées |

La clé n’est pas une colonne : mettez-la aussi dans la ligne si vous en avez besoin. Un nombre entier se lit en `long`
ou en `decimal`. Une valeur d’un autre type, ou une ligne sans la colonne, fait échouer l’étape.

La map est copiée à la soumission : arrêtez de la modifier pendant ce temps. Le workflow lit cette copie jusqu’au bout,
même si la map change ensuite. **La copie est faite une seule fois par identifiant de workflow.** Pour lire la map à
nouveau, changez l’identifiant, par exemple avec un paramètre : `workflow: stock-${version}`.

### RowFilter

`filter` est une condition. L’étape a deux sorties, à nommer dans `from` : `grosses.filter_on` donne les lignes où la
condition est vraie, `grosses.filter_off` toutes les autres, y compris celles où une valeur nulle empêche de répondre.

### Select, Drop et Rename

| Étape | Réglage | Sens |
| --- | --- | --- |
| `Select` | `columns: [ville, montant]` | Ne garde que ces colonnes, dans cet ordre |
| `Drop` | `columns: [note]` | Retire ces colonnes |
| `Rename` | `renames: { ville: commune }` | L’ancien nom, puis le nouveau. Deux colonnes peuvent échanger leurs noms |

### Apply

`columns` donne une [formule](#formules) par colonne calculée : `columns: { ttc: montant * 1.2 }`. Un nom qui existe déjà
remplace la colonne, à la même place. Les nouvelles colonnes viennent à la fin.

Une formule voit les colonnes lues, pas celles que la même étape calcule. Pour réutiliser `ttc`, ajoutez un second
`Apply`.

### Cast

| Réglage | Sens |
| --- | --- |
| `columns` | Le nouveau type de chaque colonne : `{ quantite: int }` |
| `nullOnFail` | `false` par défaut : une valeur impossible à convertir fait échouer l’étape. Avec `true`, elle devient nulle |

Tout se convertit en texte, un texte se lit comme dans un CSV, et les nombres se convertissent entre eux. Un nombre
n’est jamais arrondi pour devenir un `long` : 2.5 est refusé. Un `double` garde la valeur la plus proche.

### Fill

`columns` donne la valeur qui remplace les nulles : `columns: { ville: inconnue, montant: 0 }`. C’est une constante ou un
paramètre, du type de la colonne.

### Distinct

Garde une seule fois les lignes identiques. Avec `keyColumns: [ville]`, il reste une ligne par ville : la plus petite,
en comparant les colonnes de gauche à droite, une valeur nulle en dernier. Le résultat est donc le même à chaque
exécution. Deux nombres égaux, comme 1.5 et 1.50, comptent pour un seul.

### Check

Contrôle les lignes, puis les donne sans les changer. Si une règle n’est pas respectée, l’étape échoue et le workflow
s’arrête. L’erreur dit laquelle, avec un exemple.

| Réglage | Règle |
| --- | --- |
| `notNull` | Ces colonnes ont toujours une valeur : `[ville, montant]` |
| `unique` | Ces colonnes, prises ensemble, n’ont jamais deux fois les mêmes valeurs : `[id]` |
| `condition` | Une [formule](#formules) vraie pour chaque ligne : `montant >= 0` |
| `rows` | Le nombre de lignes : `{ least: 1, most: 100000 }`. Une seule des deux bornes suffit |

Donnez au moins une règle. Une `condition` à laquelle une valeur nulle empêche de répondre n’est pas vraie : écrivez
`montant >= 0 or montant is null` pour l’accepter. Pour `unique`, deux valeurs nulles sont égales, comme 1.5 et 1.50.

Les étapes qui lisent un `Check` commencent quand il a réussi : elles n’écrivent donc rien de faux. Celles qui lisent
directement l’étape d’avant ne l’attendent pas. Les lignes contrôlées sont gardées sur disque pendant le workflow.

L’erreur, avec les valeurs de la ligne donnée en exemple, reste dans l’état du workflow. Pour écarter des lignes sans
tout arrêter, prenez `RowFilter`.

### Aggregate

| Réglage | Sens |
| --- | --- |
| `groupBy` | Les colonnes qui forment un groupe, au moins une. Les valeurs nulles font un groupe |
| `agg` | Une ligne par colonne calculée : `montant: sum`, ou `total: { column: montant, aggregate: sum }` pour choisir son nom |

Les calculs sont `sum`, `min`, `max`, `mean` et `count`. Ils ignorent les valeurs nulles. Un groupe sans autre valeur
donne nul, et 0 pour `count`. La moyenne d’une colonne `decimal` a quatre décimales de plus que ses valeurs.

### Join

Met côte à côte les lignes de deux étapes qui ont les mêmes valeurs dans les colonnes choisies.

| Réglage | Sens |
| --- | --- |
| `left`, `right` | Les deux étapes à croiser |
| `keyColumns` | Les colonnes à comparer. Elles ont le même nom et le même type des deux côtés |
| `joinType` | Les lignes à garder, `inner` par défaut |

| `joinType` | Lignes gardées |
| --- | --- |
| `inner` | Celles qui se correspondent |
| `left`, `right`, `outer` | Les mêmes, plus celles sans correspondance à gauche, à droite ou des deux côtés |
| `semi` | Celles de gauche qui ont une correspondance, une seule fois et sans les colonnes de droite |
| `anti` | Celles de gauche sans correspondance |

Le résultat a les colonnes de gauche, puis celles de droite sans les `keyColumns`. Si une clé vient trois fois à droite,
la ligne de gauche sort trois fois. Une valeur nulle ne correspond à rien, pas même à une autre valeur nulle.

Deux colonnes ne peuvent pas porter le même nom dans le résultat : renommez-en une avant avec `Rename`.

### Lookup

Complète chaque ligne avec des colonnes prises dans une petite table, comme la région d’une ville.

| Réglage | Sens |
| --- | --- |
| `from` | Les lignes à compléter. Il en sort autant qu’il en entre |
| `lookup` | L’étape qui donne la table |
| `keyColumns` | Les colonnes à comparer, comme pour `Join` |
| `take` | Les colonnes à ajouter. Par défaut, toutes celles de la table sauf les `keyColumns` |

Sans correspondance, les colonnes ajoutées sont nulles. L’étape échoue si la table donne deux réponses pour une même clé
: gardez-en une avec `Distinct`, ou prenez un `Join`.

La table est copiée sur les membres et les autres lignes ne bougent pas. Au-delà de 16 Mio, le cluster fait un `Join`.

### Union

Réunit toutes les lignes de plusieurs étapes, sans retirer les doublons : `from: [janvier, fevrier, mars]`. Les étapes
ont les mêmes colonnes, de même type. Leur ordre peut changer : le résultat suit celui de la première.

### CsvWriter

| Réglage | Sens |
| --- | --- |
| `folder` | Le répertoire à écrire. Il reçoit `part-00000.csv`, puis `_SUCCESS` une fois complet |
| `overwrite` | `false` par défaut : un répertoire qui contient déjà un résultat est refusé. Avec `true`, ce résultat reste en place jusqu’à ce que le nouveau soit écrit, et si le calcul échoue |
| `delimiter`, `header` | Comme pour `CsvReader` |

L’ordre des lignes n’est pas garanti.

### ParquetWriter

| Réglage | Sens |
| --- | --- |
| `folder`, `overwrite` | Comme pour `CsvWriter`. Le fichier s’appelle `part-00000.parquet` |
| `decimals` | Le nombre de chiffres après la virgule des colonnes `decimal` : `{ montant: 2 }`. 10 par défaut, 30 au plus |

Les fichiers sont compressés en Snappy. Rien n’est arrondi : une valeur `decimal` qui a plus de chiffres après la
virgule que prévu fait échouer l’étape.

### JdbcWriter

Ajoute les lignes à une table qui existe déjà.

| Réglage | Sens |
| --- | --- |
| `database`, `table` | Comme pour `JdbcReader` |

Les colonnes ont le nom de celles de la table, en lettres sans accent, chiffres et `_`. Rien n’est effacé avant.

Une étape reprise n’ajoute pas deux fois les mêmes lignes : la table `legio_commits`, créée au besoin dans la base,
garde la marque de chaque écriture. Le compte doit donc pouvoir la créer, ou elle doit déjà exister. Les lignes
apparaissent par parties, et la table est complète quand l’étape est finie.

Si la base ne répond pas, l’étape attend et recommence. Si elle refuse une ligne, une colonne ou la table, l’étape
échoue. L’erreur ne montre ni adresse ni mot de passe. Le détail est dans le journal du membre.

### MapWriter

Range chaque ligne dans une map du cluster.

| Réglage | Sens |
| --- | --- |
| `map` | Le nom de la map. Elle est créée au besoin |
| `key` | La colonne qui donne la clé, de type `string`, `long` ou `date` |

La valeur est un `Row` avec toutes les colonnes, clé comprise. Une ligne remplace celle qui a la même clé dans la map. Les
autres entrées restent.

L’étape échoue si une clé est nulle ou vient deux fois. Gardez alors une ligne par clé avec `Distinct` ou `Aggregate`.
Les lignes apparaissent par parties, et la map est complète quand l’étape est finie. Une étape reprise écrit les mêmes
lignes à nouveau : ne modifiez pas ces entrées avant la fin.

Pour lire la map en Java : `node.<String, Row>memberMap("stocks").get("stylo")`.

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
`{ type: RowFilter, from: ventes, filter: "ville in ('Lyon', 'Lille')" }`. Sur une ligne, une valeur qui contient `${…}`
demande aussi des guillemets : `folder: "rapport-${version}"`.

## Ce que le cluster exécute

Une étape du fichier n’est pas toujours une étape du workflow. Un lecteur, un filtre, un croisement et les étapes sur
les colonnes sont calculés au passage, avec l’étape qui suit. Le cluster ne garde sur disque que ce qui le mérite : un
total, un `Distinct`, un `Check`, et des lignes lues par plusieurs étapes. `workflow status` montre donc `par-ville` et
`sortie`, pas `ventes` ni `grosses`. Il montre aussi chaque `MapReader`, comme une entrée du workflow. La page **Workflows**
montre toutes les étapes du fichier, et dit où chacune est calculée.

Le cluster garde le fichier et les valeurs de ses paramètres jusqu’à `forget`. L’exploitation peut les lire : ne mettez
aucun mot de passe dans le fichier, même dans un commentaire.

### Répartir une grosse source

Les membres se partagent la lecture par morceaux. Le découpage dépend de la source :

| Source | Un morceau |
| --- | --- |
| `CsvReader` | Une part de 64 Mio d’un fichier. Avec `multiline: true`, un fichier entier |
| `ParquetReader` | Un « row group » d’un fichier |
| `JdbcReader` | Une part de `ranges`. Sans `ranges`, un seul membre lit toute la table |
| `MapReader` | Une partition de la map |

`Aggregate`, `Distinct`, `Check`, `Join` et `MapWriter` répartissent ensuite les lignes selon leur clé. Les autres étapes
calculent chaque ligne là où elle a été lue. Un seul membre écrit le résultat final, en un seul fichier pour le CSV et le
Parquet.

### Changer de version

Les classes des étapes viennent des membres. Un workflow en cours se termine avec la version de Legio qui l’a commencé.
