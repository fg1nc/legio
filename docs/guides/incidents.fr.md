[Guide de Legio](../README.fr.md) · [English](incidents.md)

<!-- À garder synchronisé avec incidents.md. -->

# Retrouver un incident dans Observatory

Ouvrez **Journal** sur le service qui observait le cluster au moment de l’incident.
Après une fermeture du navigateur, utilisez la même console en cours d’exécution ou le
même serveur. Le bas de la page indique combien de relevés elle a récupérés. Dans **Accueil**, sélectionnez la période du graphique.

## Lire et filtrer le journal

Chaque ligne donne l’heure, le niveau, la source et l’événement, du plus récent au plus ancien.

| Niveau | Événements |
|---|---|
| Erreur | Membre `DEAD`, aucun membre de données, alerte déclenchée |
| Attention | Membre `SUSPECT` ou absent, redondance `AT_RISK`, groupe Raft sans leader, collecte interrompue |
| Rétabli | Retour à `ALIVE` ou `SAFE`, fin d’alerte, reprise de la collecte |
| Info | Les autres changements |

- **Rechercher** : la touche `/` place le curseur dans le filtre. Tous les mots doivent être présents,
  sans tenir compte des accents ni des majuscules. L’identifiant complet d’un membre fonctionne aussi.
- **Choisir une plage** : cliquez sur une barre de l’histogramme ou faites glisser sur plusieurs.
- **Ouvrir une ligne** : le détail mène aux partitions concernées ou à la fiche du membre encore présent.
  **Tout voir à ± 1 min** retire les filtres et montre ce qui s’est passé autour.
- **Partager** : les filtres sont dans l’adresse de la page.
- **Exporter** : enregistre les lignes affichées, avec les adresses des membres.
  Pour un envoi au support, préférez le diagnostic pseudonymisé ci-dessous.

Quand vous descendez dans la liste, elle cesse de bouger. Un bouton annonce les nouveaux événements.

## Ce que le service observe

Chaque service web conserve en mémoire 720 relevés espacés d’environ cinq secondes
(environ une heure) et, séparément, les 500 derniers changements. La collecte continue
sans navigateur. Une **console lite** interroge le cluster, un **serveur** ou une
**console de données** observe sa vue locale pour limiter le trafic entre membres.
Les mesures de la JVM et les opérations HTTP restent celles du processus observateur.

Le premier relevé est local. Si la vue est partielle, un nombre de transferts observés
ne représente qu’une partie du cluster. Le graphique laisse le total inconnu.
La liste signale apparitions, absences, changements d’état ou de génération des membres,
changements de primaire (jusqu’à huit numéros de partition par événement), variations
des transferts et de la redondance connue. Une opération brève ou deux transferts
qui se compensent entre deux relevés peuvent passer inaperçus.

Les changements de mandat et de leader des [groupes Raft](observatory-cp.fr.md)
sont aussi enregistrés. Pour ces observations CP, la console interroge les membres
de données annonçant CP, y compris si elle est lancée avec `--data`.
La page du serveur conserve la vue locale.

## Télécharger un diagnostic pour le support

Dans **Journal**, sélectionnez **Archive (.zip)**. Le navigateur
enregistre une archive locale. Aucun envoi vers un service tiers n’est déclenché.
Vérifiez le contenu avant de le partager. Les heures et volumes peuvent suffire à
reconnaître un incident même quand les noms sont remplacés.

| Fichier | Contenu |
|---|---|
| `configuration.json` | Version du format, date du relevé, interruption éventuelle, nombres de partitions et de sauvegardes demandées |
| `topology.json` | Comptages par membre, rôle lite, état, octets primaires connus, transferts observés et redondance si la vue est complète |
| `events.json` | Heure, catégorie et pseudonyme éventuel des 500 derniers événements du service |
| `observer.json` | Heure de génération, processeurs et tas JVM du processus qui prépare l’archive |

Les dates sont en millisecondes depuis l’époque Unix. Les pseudonymes `n1`, `n2`, etc.
relient les membres aux événements dans cette archive uniquement. Les champs libres,
adresses, noms de maps, clés, valeurs, attributs, secrets et journaux bruts sont exclus.
En cas de panne, la topologie est celle du dernier relevé disponible. Vérifiez sa date
et les indicateurs `interrupted`, `complete` et `truncated`. Un volume inconnu vaut `null`.

Le téléchargement `GET /api/observatory/diagnostic.zip` nécessite la session de la
console ou les droits d’administration du serveur web. Chaque service traite un seul
export à la fois (429 si occupé). L’archive présente au plus 256 membres, avec un budget
de génération de deux secondes et 256 Kio avant et après compression. Avant le premier
relevé ou en cas de dépassement, le service répond 503.

## Limites de conservation

Une interruption de collecte ou un intervalle supérieur à 6,5 secondes est signalé à la reprise.
Les heures sont affichées dans le fuseau du navigateur, en tenant compte du décalage
avec l’horloge du service. L’onglet complète cet historique avec ses propres observations
plus fréquentes, jusqu’à 24 heures pour le graphique. Ces observations disparaissent à sa fermeture.

Un redémarrage du service, une nouvelle génération locale, un changement de cluster ou un
retour en arrière de l’horloge réinitialise la collecte. Aucun relevé n’est écrit sur disque.
Le point de lecture `GET /api/observatory/history` suit les mêmes droits que la vue en direct.
Il contient les identifiants et adresses des membres. Réservez-le aux personnes autorisées.

## Configurer les alertes

Ouvrez **Alertes** en bas du menu, adaptez les seuils et sélectionnez **Appliquer**. Les réglages
restent dans ce navigateur pour le cluster et le membre observateur, si le stockage
local est disponible. La surveillance fonctionne dans l’onglet en direct, sans envoi externe.

| Signal | Seuil initial inclus | Source |
|---|---:|---|
| Tas JVM utilisé | ≥ 85 % du maximum | Processus qui sert cette page |
| Partitions et blocs à risque | ≥ 1 | Vue complète du cluster. L’absence de membre de données déclenche aussi la règle |
| Latence de lecture p99 | ≥ 100 ms | Lectures HTTP locales sur 30 s, indisponibles sur une console sans API de map |
| Échéance d’un certificat | ≤ 30 jours | Première échéance des nœuds approuvés, si le registre est consultable depuis la console |

La durée commune vaut 10 secondes par défaut. Zéro déclenche au premier relevé.
Une interruption de plus de 6,5 secondes ou une mesure absente interrompt le décompte.
Une alerte active reste ouverte tant qu’un relevé valide ne confirme pas le retour à la normale.
Le **Journal** indique une fois chaque déclenchement et chaque retour à la normale dans
l’onglet. La fermeture de la page efface ces alertes locales. Le service ne les rejoue pas.
