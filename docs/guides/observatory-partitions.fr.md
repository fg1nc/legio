[Guide de Legio](../README.fr.md) · [English](observatory-partitions.md)

<!-- À garder synchronisé avec observatory-partitions.md. -->

# Repérer une partition très sollicitée

Dans **Partitions**, onglet **Équilibre**, comparer les trois colonnes. Chacune affiche
une mesure par membre et un trait à la moyenne. Un membre peut héberger peu de primaires et concentrer
l’essentiel du trafic. Cliquer sur son adresse pour filtrer la grille, ou sur
un numéro de partition pour examiner son primaire, ses copies et ses transferts.

| Indicateur | Ce qui est compté | Ce qui est exclu |
| --- | --- | --- |
| Primaires | Partitions attribuées au membre par la vue courante | Copies de secours |
| Volume des maps | Octets des clés et valeurs sérialisées des entrées vivantes sur les primaires | Copies de secours, marqueurs de suppression et blocs de fichiers |
| Activité des maps | Opérations par clé évaluées sur le primaire par seconde, lectures et écritures confondues | Lectures servies par le cache local, balayages de table, réplication, pings et opérations refusées avant évaluation |

Pour partir d’un membre, ouvrir son volet dans **Membres** puis cliquer sur
**Ses partitions**. La grille filtrée contient aussi ses copies de secours.
**Comparer les membres** ouvre l’onglet **Équilibre**, limité aux primaires.

## Interpréter les écarts

La comparaison porte sur les membres de données `ALIVE`. Pour chaque colonne, le
rapport compare la mesure à la moyenne arithmétique des membres mesurés. Un
rapport de 2 × signifie que le membre porte deux fois la moyenne. Le repère
apparaît en couleur à partir de **1,5 ×**. Une moyenne nulle ne donne aucun rapport.

Pour les partitions, la référence est la moyenne des **partitions** mesurées
parmi ces mêmes membres. L’onglet propose jusqu’à trois raccourcis par colonne
à partir de **3 ×** cette moyenne, par ordre décroissant. Les filtres conservent
la moyenne du cluster. Le volet d’une partition donne le rapport pour les autres partitions.

Ces seuils sont des repères visuels. Une seule clé active dans une map presque
vide peut produire un rapport élevé sans dégrader le service. Avant d’intervenir,
vérifier les quantités absolues, les transferts en cours, la durée de l’écart et
les [latences observées à l’entrée HTTP](observatory-http.fr.md).

## Comprendre les mesures absentes

Le service ajoute au rapport de stockage existant les octets et le compteur
cumulé local du primaire. Le champ `partitions[].load` de `GET /info` contient
`bytes` et `operations`, ou `null` si le primaire actif ne fournit aucune mesure.
Dans l’API Java, utiliser `PartitionInfo.load()` sur le résultat de
`clusterInfo()`. La vue locale `info()` ignore les mesures des autres membres.

Le navigateur calcule le débit entre deux relevés reçus à 6,5 secondes
d’intervalle au maximum. La durée réelle est indiquée. Un lot compte par clé
évaluée. Une tentative réessayée peut compter plusieurs fois. Le compteur
inclut les appels Java et HTTP traités par le primaire. Son périmètre diffère
donc des requêtes HTTP reçues par un serveur.

Une première lecture, un redémarrage, une nouvelle époque, un changement de
primaire, une baisse du compteur ou un relevé absent interrompent le calcul.
Un tiret indique une valeur inconnue. Une seule partition sans mesure empêche
le calcul du total correspondant pour le membre. Les moyennes excluent les
inconnues mais incluent les zéros mesurés. Vérifier les fractions de couverture,
en particulier pendant une migration ou avec des membres de versions différentes.

## Isoler les partitions pendant un incident

Dans **Journal**, cliquer sur le détail d’un changement de primaire pour
retrouver toutes les partitions concernées, y compris au-delà des huit numéros
du résumé. La grille montre leur état **actuel**. Un ancien événement sans
identifiants reste consultable sous forme de texte.

Dans l’onglet **Grille**, choisir un membre ou saisir un numéro exact. **Sans copie** conserve les
partitions auxquelles il manque une copie complète, **En transfert** celles
qui migrent ou se synchronisent. Activer les deux pour voir leur intersection.
Les compteurs des boutons se rapportent au membre, au numéro et à l’événement
sélectionnés, avant intersection. Le compteur final suit les rafraîchissements.
**Tout afficher** rétablit la grille entière.

Au clavier, la grille est un seul arrêt de la touche Tab. Les flèches, `Début` et `Fin` passent d’une partition à l’autre.
`Entrée` ouvre le détail de la partition. Appuyer à nouveau pour le fermer.

Dans une vue partielle, un membre non interrogé ne suffit pas à établir un
risque. La grille utilise le total du collecteur pour distinguer cette situation
d’un membre interrogé qui ne répond plus.
