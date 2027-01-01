[Guide de Legio](../README.fr.md) / Workflows en YAML · [English](workflow-files.md)

<!-- À garder synchronisé avec workflow-files.md. -->

# Décrire un workflow dans un fichier

Un fichier YAML suffit pour lire des données, les filtrer, les totaliser et écrire le résultat. Il n’y a pas de Java à écrire. Le cluster répartit le travail et le reprend après un arrêt.

Le format est en première version et peut encore changer.

## 1. Lancer l’exemple

À la racine du dépôt :

```bash
./gradlew demo -Pdemo=workflow-yaml
```

Trois membres lisent 20 000 ventes, gardent celles de plus de 100 €, puis écrivent un total par ville. La sortie montre le fichier, deux fautes signalées avec leur ligne, puis le rapport.

## 2. Écrire votre fichier

Créez un répertoire avec ce fichier `stock.csv` :

```csv
produit;quantite;prix
stylo;12;1.20
cahier;3;4.50
gomme;;0.80
classeur;40;6.00
```

À côté, créez `stock.yaml` :

```yaml
format: 1
workflow: stock-${version}
parameters:
  version: string
  minimum: { type: decimal, default: 14 }
steps:
  stock:
    type: CsvReader
    path: stock.csv
    delimiter: ;
    columns: { produit: string, quantite: int, prix: decimal }
  gros:
    type: RowFilter
    from: stock
    filter: quantite * prix > ${minimum}
  a-garder:
    type: CsvWriter
    from: gros.filter_on
    folder: gros-${version}
  reste:
    type: CsvWriter
    from: gros.filter_off
    folder: reste-${version}
```

Une étape lit l’étape nommée dans `from`. Un filtre a deux sorties : `filter_on` pour les lignes qui passent, `filter_off` pour toutes les autres.

## 3. Le lancer

```bash
./gradlew demo -Pdemo=workflow-yaml -Pfile=/chemin/stock.yaml -Pvalues=version=v1
```

Les chemins du fichier partent de son répertoire. Vous y trouvez ensuite :

- `gros-v1/part-00000.csv` : `stylo` et `classeur`
- `reste-v1/part-00000.csv` : `cahier`, et `gomme` dont la quantité manque

Ajoutez `-Pserve=600` pour garder les [pages du workflow](workflows.fr.md) ouvertes dix minutes après le calcul. La démo affiche l’adresse à ouvrir dans le navigateur.

Pour un second lancement, changez la version : un répertoire déjà écrit est refusé.

### Revoir le fichier dans la page web

Dans **Workflows**, les exécutions sont rangées sous leur fichier, avec leurs paramètres et leur durée. Cliquez sur une exécution :

- **Graphe** montre les étapes du fichier et leurs liens. Une étape en bleu clair n’a pas de durée à elle : ses lignes passent directement dans une autre étape. Cliquez dessus pour savoir laquelle.
- **Fichier** montre le fichier tel qu’il a été soumis. En face de chaque étape : ses lignes, sa durée, ou l’étape qui la calcule. **Tel qu’écrit** remet les `${…}` à la place des valeurs.

![Le fichier d’un workflow, avec ce que chaque étape a fait](../images/workflow-file.png)

Toute personne qui a accès à cette page lit le fichier et ses paramètres. **N’y écrivez jamais de mot de passe.**

## 4. Corriger une faute

Remplacez `prix >` par `pris >`, puis relancez. Rien n’est calculé, et le message dit où regarder :

```
line 15, step 'gros': in 'quantite * pris > ${minimum}', unknown column 'pris': did you mean 'prix'?
```

## 5. Préparer les colonnes

Remettez `prix`, puis ajoutez ces étapes à la fin du fichier :

```yaml
  complet: { type: Fill, from: stock, columns: { quantite: 0 } }
  montants: { type: Apply, from: complet, columns: { montant: quantite * prix } }
  rapport: { type: Select, from: montants, columns: [produit, montant] }
  sortie: { type: CsvWriter, from: rapport, folder: "rapport-${version}" }
```

Relancez avec `-Pvalues=version=v2`. `rapport-v2/part-00000.csv` contient les quatre produits et leur montant, avec 0.00 pour `gomme`.

D’autres étapes retirent une colonne (`Drop`), la renomment (`Rename`), changent son type (`Cast`) ou retirent les lignes en double (`Distinct`).

Pour arrêter le workflow quand les données ne sont pas celles attendues, ajoutez un `Check`, et faites-le lire par l’étape suivante :

```yaml
  controle: { type: Check, from: stock, notNull: [produit], unique: [produit], rows: { least: 1 } }
  complet: { type: Fill, from: controle, columns: { quantite: 0 } }
```

Rien n’est écrit à partir de ces lignes avant la fin du contrôle.

## 6. Croiser deux fichiers

À côté du premier fichier, créez `rayons.csv` :

```csv
produit;rayon
stylo;écriture
cahier;papier
classeur;papier
```

Ajoutez ensuite ces étapes :

```yaml
  rayons: { type: CsvReader, path: rayons.csv, delimiter: ;, columns: { produit: string, rayon: string } }
  ranges: { type: Lookup, from: montants, lookup: rayons, keyColumns: [produit] }
  par-rayon: { type: Aggregate, from: ranges, groupBy: [rayon], agg: { montant: sum } }
  sortie-rayons: { type: CsvWriter, from: par-rayon, folder: "rayons-${version}" }
```

Lancez avec `-Pvalues=version=v3`. `rayons-v3/part-00000.csv` contient 14.40 pour `écriture` et 253.50 pour `papier`. `gomme` n’est dans aucun rayon : son montant, 0.00, est sur une ligne sans rayon.

`Lookup` complète des lignes avec une petite table. Pour croiser deux grandes tables, prenez `Join`. Pour mettre bout à bout les lignes de plusieurs fichiers, prenez `Union`.

Pour lire ou écrire du Parquet au lieu du CSV, prenez `ParquetReader` et `ParquetWriter`. Pour une table d’une base, prenez `JdbcReader` et `JdbcWriter` : le fichier donne seulement le nom de la base, et [les membres gardent son adresse et son mot de passe](../../legio-workflow-yaml/README.fr.md#donner-accès-à-une-base). Pour une map du cluster, prenez `MapReader` et `MapWriter` : la map est copiée quand vous soumettez le fichier, et le workflow lit cette copie.

## 7. Le lancer sur votre cluster

Le fichier peut rester sur votre poste. Les données, elles, sont dans un répertoire que tous les serveurs voient.

Il faut trois serveurs. Donnez à chacun ces réglages, avec son propre `LEGIO_NODE_ID` et sa machine dans `LEGIO_HOST` :

```bash
export LEGIO_NODE_ID=A LEGIO_HOST=machine-1 LEGIO_CP_VOTERS=A,B,C
export LEGIO_DATA_DIR=/var/lib/legio LEGIO_PERSISTENCE_SYNC=always
export LEGIO_PERSISTENT_MAPS='durable-objects*'
export LEGIO_WORKFLOW_FILES=/partage/legio
export LEGIO_HTTP_TOKEN_FILE=/run/secrets/legio-token
```

Puis, depuis votre poste, avec [`legio`](../../legio-cli/README.fr.md) :

```bash
export LEGIO_SERVER=https://machine-1:8080 LEGIO_TOKEN_FILE=legio-token
legio workflow check stock.yaml version=v1
legio workflow submit stock.yaml version=v1
legio workflow status stock-v1
```

`check` donne les fautes avec leur ligne, sans rien calculer. `submit` lance le calcul et rend la main aussitôt. `status` montre l’état de chaque étape, et la raison d’un échec.

Si la réponse à `submit` se perd, relancez la même commande : le calcul n’a lieu qu’une fois. Pour laisser quelqu’un lancer des fichiers sans lui donner le jeton opérateur, créez-lui un jeton avec le [droit `workflow`](../reference/security.fr.md#sécurité).

### Depuis une application Java

```java
var file = WorkflowFile.read(Path.of("stock.yaml"));
var workflow = file.workflow(DurableBatches.on(node, "objects"), Map.of("version", "v1"));
Workflows.on(node, "objects").submit(workflow);
```

Chaque membre a besoin du module `legio-workflow-yaml` et du répertoire des fichiers, donné par `LEGIO_WORKFLOW_FILES`. Un `legio-server` contient déjà le module. Suivez ensuite l’exécution comme pour [tout workflow](workflows.fr.md#4-soumettre-et-suivre).

Toutes les étapes, leurs réglages et les formules sont décrits dans la [référence du module](../../legio-workflow-yaml/README.fr.md).
