[Guide de Legio](../README.fr.md) · [English](observatory-cp.md)

<!-- À garder synchronisé avec observatory-cp.md. -->

# Examiner le consensus et les verrous dans Observatory

Ouvrez **Membres → Consensus** dans `legio-console --ui` ou sur la page en lecture seule
d’un serveur. Avec trois serveurs configurés avec `LEGIO_CP_MEMBERS=3`, la console
lite peut suivre les élections sans devenir votante. L’observation fonctionne
même si le service CP est désactivé sur la console.

## Lire les groupes

Chaque groupe Raft élit son propre leader. Pour une attente sur un verrou, examinez
**cp-structures**. Repérez le mandat, les adresses des votants et leurs rôles.
Un index appliqué inférieur à l’index validé indique des commandes restant à appliquer.
Les colonnes montrent la vue de chaque votant au moment du relevé. Pendant une
élection, plusieurs vues peuvent diverger. La synthèse privilégie le mandat le plus
élevé observé puis le témoignage direct du leader.

| Indication | Interprétation |
|---|---|
| Majorité contactée | Le leader a validé une entrée de son mandat et le contrôle de contact de Raft a vu une majorité récemment. |
| Contact majoritaire perdu | Au moment du relevé, le leader ne constatait plus de majorité récente. Il peut déjà avoir cédé son rôle. |
| Quorum inconnu | Aucun relevé exploitable du leader ou son mandat vient de commencer. |
| Quorum mesuré par le leader | Page d’un serveur qui n’est pas le leader du groupe. Lui seul mesure le contact avec la majorité. |
| Non interrogé | Page d’un serveur, pour un autre votant que lui. Ce n’est pas une panne. |
| Aucun leader observé | Les votants interrogés au mandat retenu ne connaissent pas de leader. |
| Source indisponible | Aucune réponse exploitable d’un votant. Un membre `FAILED` a cessé de participer après une erreur de stockage. |

Cliquez sur **Voir les élections** pour retrouver les changements de mandat et de
leader dans les [événements](incidents.fr.md). La perte d’un relevé ne génère pas
d’événement de perte de leader. Une élection très brève peut échapper aux relevés.

## Vérifier les verrous

Le tableau affiche les verrous détenus sur la copie appliquée du leader de
`cp-structures` ayant eu un contact majoritaire récent. Une acquisition répétée
par le même détenteur augmente le compteur. Une demande en file augmente le nombre
en attente. Après la dernière libération, le verrou quitte la liste ou passe au
premier demandeur. L’absence de télémétrie reste distincte d’une liste vide.

La vue présente les 100 premiers verrous par nom et le nombre total. Les noms
sont abrégés après 128 caractères. Utilisez des noms applicatifs sans données
sensibles. Les identifiants de session et de thread, secrets et jetons de clôture
(*fencing tokens*) restent exclus. Les relevés ne créent aucune session, ne
prolongent aucun bail et n’inscrivent aucune commande dans Raft. Pour entrer
dans une section critique, utilisez toujours l’API du verrou.

## Périmètre et accès

- La console, lite ou `--data`, interroge jusqu’à 32 membres de données annonçant
  CP, dans leur ordre d’arrivée, sur le transport du cluster. Le délai par membre
  est d’une seconde. La couverture affichée inclut les membres CP non votants.
- La page du serveur observe uniquement sa propre copie. Sur un suiveur,
  utilisez la console pour consulter les verrous du leader et les rôles distants.
- Le service relève les groupes environ toutes les cinq secondes, même après
  fermeture du navigateur. Après 13 secondes sans relevé, la vue indique que
  la mesure est périmée. L’API `GET /api/observatory/cp` lit le dernier relevé
  en mémoire avec les droits opérateur du serveur ou la session de la console.
