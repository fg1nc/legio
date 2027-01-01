[Guide de Legio](../README.fr.md) · [English](observatory-flux.md)

<!-- À garder synchronisé avec observatory-flux.md. -->

# Suivre une clé et observer les flux TCP

Ouvrez **Membres → Flux** dans [Observatory](../reference/observability.fr.md#console-web), sur un serveur
ou avec `legio-console --ui`. Un membre lite peut observer les membres de données.
Sur un serveur protégé, utilisez un jeton opérateur.

![Flux sur trois membres de données et un observateur lite](../images/observatory-flux.png)

## Essai sur un cluster local

1. Lancez les deux serveurs du [guide de démarrage](getting-started.fr.md) et ouvrez
   Observatory sur <http://localhost:8080/>.
2. Ouvrez **Membres → Flux**. Saisissez `orders`, choisissez **Texte**, indiquez `A-42` et cliquez
   sur **Suivre**. Attendez l’affichage du primaire et du secours. La partition est
   calculée à partir de la clé, même quand aucune entrée n’existe encore.
3. Dans un terminal, lancez `curl -X PUT --data payée http://localhost:8080/maps/orders/A-42`
   puis `curl http://localhost:8081/maps/orders/A-42`.
   Retrouvez l’écriture, la lecture et la réplication dans **Activité de la clé**.
4. Si le primaire change, le bandeau indique l’heure d’observation et les deux membres.
   **Suivre le primaire** recentre le diagramme TCP sur le nouveau primaire.
5. Cliquez sur **Arrêter** pour effacer le suivi de la clé. Le diagramme TCP reste actif.
   Changer d’onglet dans Observatory ferme les deux observations.

## Lire les mesures

- **Clé.** Choisissez le type stocké. Les codecs de l’API commune stockent du texte,
  y compris pour un nombre. Pour une map native, choisissez selon le type Java de la clé
  (`String`, `Integer`, `Long` ou `UUID`). Les maps internes et les maps configurées
  comme chiffrées sur l’observateur sont exclues.
- **Placement.** Les membres affichés sont ceux affectés à la partition. Le numéro de
  partition ouvre la grille. Vérifiez-y les états de synchronisation des copies.
- **Activité.** Les compteurs indiquent les écarts entre deux relevés, espacés d’environ
  deux secondes. Le primaire compte les lectures traitées, même sans valeur, et les mutations
  appliquées, même si le client n’a pas reçu la réponse. Les lectures servies par un cache
  proche ne passent pas par lui. Chaque secours compte les messages de réplication acceptés,
  y compris les reprises. Les relevés des copies ne sont pas simultanés. On ne peut donc pas
  en déduire qu’une écriture particulière a été acquittée par tous les secours.
- **Débit.** Choisissez un membre pour afficher ses échanges avec trois pairs à la fois.
  Les flèches indiquent le sens des octets de requêtes et de réponses terminées sur TCP,
  hors encadrement et TLS. La densité des points augmente avec le débit. Les mesures incluent
  les autres clés, les calculs et les sondes d’observation. Aucun ping de test n’est lancé.
  Les débits restent lisibles si les animations sont réduites.
- **Interruptions.** Un tiret indique un débit inconnu. Après une reconnexion, une pause
  ou un changement de génération, il faut deux relevés comparables. L’onglet masqué
  suspend la collecte. Les huit dernières lignes d’activité restent dans l’onglet ouvert.

## Limites de collecte

Le [service HTTP](../../legio-server/README.fr.md#diagnostic-réseau) envoie la clé dans le corps
de la requête. Chaque membre interrogé garde en mémoire la clé sérialisée et ses compteurs
pendant huit secondes après la dernière demande, puis les retire au prochain entretien.
Le suivi ne lit aucune valeur et ne prolonge pas la durée de vie de l’entrée.
Le nom de la map est limité à 256 caractères et la clé sérialisée à 4 096 octets.
Le primaire et les sept premiers secours au maximum sont interrogés. Un membre accepte
huit clés distinctes simultanément. Une réponse manquante ou une limite atteinte donne
**Mesure indisponible**. Une nouvelle série commence après expiration.
