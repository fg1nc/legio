# Lots durables : décisions de conception

**Décisions du 28 décembre 2026**, première étape de la [version 1.6.0](VERSIONS-STABLES.md#160--calcul-durable-après-extinction).
Le mode d’emploi est dans [`legio-batch`](../legio-batch/README.md#figer-le-code-et-les-entrées).

[But](#le-but) · [Décisions](#ce-qui-est-décidé) · [Options écartées](#options-écartées) · [Suite](#ce-qui-reste-à-faire)

## Le but

Un calcul long doit pouvoir se terminer après l’arrêt de toutes les machines, **avec le code et les données du départ**. Si le
portefeuille ou le programme changeait entre l’arrêt et la reprise, un même rapport mélangerait deux versions sans que personne
le voie. Legio en garde donc une copie sur disque avant de répondre « accepté ».

## Ce qui est décidé

| Question | Décision | Conséquence |
|---|---|---|
| D’où vient le code ? | Des JAR envoyés avec toutes leurs dépendances | Rien à installer sur les membres. Une classe oubliée est nommée dans l’erreur |
| D’où viennent les données ? | D’une copie nommée de chaque map lue, refusée si une écriture passe pendant la copie | Arrêter les écritures dans cette map le temps de la copie |
| Quelle version pour reprendre ? | La même version de Legio et la même version majeure de Java | Finir les lots avant une mise à jour |
| Quel cluster ? | Au moins trois votants fixes sur trois machines déclarées, une copie de secours, écriture disque attendue | Sinon la demande est refusée et la cause nommée |
| Quand un résultat compte-t-il ? | Quand son segment est sur le disque de deux membres, puis désigné par le registre | Un indice ne compte qu’une fois, même si deux membres reprennent le lot |
| Et si un membre manque ? | Le lot attend sa seconde copie. Il s’arrête si un membre revient sans écriture disque | Jamais de résultat publié qu’un arrêt effacerait |
| Qui relance après un arrêt ? | Les membres eux-mêmes, dès que les données sont servies | Personne n’a à renvoyer la demande |
| Et une pause ou une annulation ? | Écrite sur disque **avant** d’agir sur le lot | En cas d’arrêt entre les deux, le lot ne repart pas contre l’avis de quelqu’un |
| Que contient une sauvegarde ? | Les maps, avec une copie de chaque décision | Une seule sauvegarde suffit. Le registre des votants n’y est pas |
| Qui relance après une restauration ? | Un opérateur, avec `recover()` | Legio ne peut pas savoir si l’ancien cluster tourne encore |
| Qu’est-ce qui est effacé ? | Seulement ce qu’aucun lot connu n’utilise, et seulement sur demande | La place n’est pas rendue tant que l’application n’oublie pas ses lots finis |
| Et une fonction qui fait tomber les membres ? | Dix tentatives de suite sans segment, comptées sur disque | Le cluster ne redémarre pas en boucle |
| `legio-server` ? | Il participe dès que `LEGIO_CP_VOTERS` est défini | Même usage en application embarquée et en serveur |
| Comment lancer sans application Java ? | Une commande envoie les JAR, puis le nom d’un `record` et le texte de ses paramètres | Les serveurs n’ont pas à connaître la classe. Le jeton opérateur est exigé |
| Que dit le suivi quand un membre se tait ? | Que le nombre est inconnu, jamais zéro | Le risque n’est pas sous-estimé |
| Combien d’indices ont été recalculés ? | Une borne haute : au plus un segment par reprise. Le compte exact est parti avec le membre arrêté | L’affichage dit « au plus » |
| Un lot apparaît-il par son nom dans les métriques ? | Non. Elles additionnent les lots de chaque membre | Un identifiant par lot ferait grossir Prometheus sans fin. Le nom se lit dans la console |

Legio ne transforme **jamais** une demande durable en simple lot détaché. Un objet absent ou abîmé arrête le lot avec son nom, sans
essayer une autre version.

**Ce que Legio ne peut pas vérifier.** Une fonction peut toujours lire l’heure, appeler une base ou tirer un nombre au hasard. Elle
ne doit dépendre que de l’indice, de ses paramètres et des données figées. Legio se fie aussi aux noms de machine déclarés.

## Options écartées

- **Se servir du code installé sur les membres**, contrôlé par empreinte. Il faudrait inventorier tout le classpath, et rien ne
  permettrait de le reconstituer sur une machine neuve.
- **Copier une map pendant qu’on y écrit.** C’est la sauvegarde à chaud, [prévue en 1.10](VERSIONS-STABLES.md#1100--stockage-et-sauvegardes).
- **Suspendre toutes les écritures du cluster** pendant la copie. Toutes les applications s’arrêteraient pour une seule map.
- **Reprendre avec une autre version en prévenant.** L’avertissement serait facile à manquer, et le rapport resterait mélangé.
- **Garder les jobs eux-mêmes sur disque.** Les tâches planifiées et les services reviendraient aussi après un arrêt, sans que
  personne l’ait demandé.
- **Nettoyer sans qu’on le demande.** Une copie figée le matin pour un calcul du soir disparaîtrait. L’application choisit la durée.
- **Garder les objets figés dans `legio-files`.** Leurs noms ne survivent pas à l’arrêt de tout le cluster. Les maps persistantes y
  survivent, mais les données figées **occupent aussi la mémoire**, une fois par copie.

## Ce qui reste à faire

- Regrouper les écritures disque de la map de sortie. Chaque ligne y attend encore le disque, trop lent pour un million de lignes.
- Rendre son vote à une machine remplacée, sans passer par une restauration complète.
