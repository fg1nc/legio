# Qualification, banc d’essai et simulations

Les campagnes d’essai sont indépendantes des versions de la [roadmap fonctionnelle](VERSIONS-STABLES.md).
Les scénarios ci-dessous servent à préparer les campagnes. Un résultat n’est valable que pour la révision, le matériel et les paramètres consignés dans son rapport.

## Nombre de graines

Une campagne allégée de 50 graines fixes et 50 datées sert à détecter rapidement des régressions.
La campagne complète demande 1 000 graines fixes et 1 000 datées par scénario sans plafond.
Le nombre de tests JUnit ne donne pas le nombre de graines exécutées. Signaler séparément chaque échec, interruption ou preuve manquante.

## Protocole commun

- Conserver le SHA, les commandes, les images, les graines et les rapports. Distinguer les résultats existants des campagnes restant à confirmer.
- Couvrir l’installation, la migration depuis la stable précédente et le retour arrière, avec restauration documentée si le format change. Contrôler API Java, protocole, formats persistés et clients.
- Documenter le débit et la latence de référence sur le même banc. Les seuils proposés pour ouvrir une analyse sont une baisse de débit supérieure à 10 % ou une hausse du p99 supérieure à 15 %.
- Signaler les défauts de sûreté des données ou de droits dans une issue. Reprendre les contrôles affectés après correction ou retrait du changement.
- Les fonctionnalités de calcul comme les simulations reproductibles et la démo Monte-Carlo restent dans la roadmap produit. Leurs mesures et scénarios de panne sont suivis ici.

## Scénarios par domaine

### Lots liés à une session

Comparer 10 000 et 1 000 000 d'indices à fenêtre identique. Vérifier les plafonds de mémoire client et de paquets en vol. Chaque index reçoit une issue unique sur lot achevé. Tester erreurs métier, membre lent, exécuteur perdu et client interrompu.

### Lots détachés et reprise à chaud

Tuer client et coordinateur séparément. Perdre une réponse de soumission et une réponse de publication. Isoler la minorité, faire revenir l'ancien propriétaire, vérifier qu'il ne publie rien. Contrôler qu'un autre utilisateur ne peut lire ou annuler le job.

### Calcul durable après extinction

Couper toutes les JVM après acceptation, pendant une écriture, après validation et avant réponse finale. Comparer le résultat à la référence et les indices validés au journal de référence. Restaurer sur machines vierges. Mesurer temps de reprise et volume rejoué. Aucun reçu durable sans objets récupérables dans le modèle de panne retenu.

### Partage équitable du cluster

Vérifier les réservations sur machines hétérogènes, la progression du travail de fond sous charge et le respect des plafonds. Comparer avec et sans spéculation. Documenter les limites des quotas en JVM partagée.

### Workflows durables

Refuser un cycle avant lancement. Arrêter le cluster après une branche terminée. Vérifier qu'elle conserve sa contribution et que l'export de référence ne crée qu'un effet métier grâce à sa clé d'idempotence.

### Données événementielles

Tester la frontière snapshot/abonnement sous écritures concurrentes, la migration d'une partition et l'expiration de rétention. Détecter les trous. Vérifier l'unicité sur destination transactionnelle et démontrer la déduplication sur destination rejouable.

### Stockage et sauvegardes

Restaurer sur un cluster vierge une sauvegarde prise sous écritures, vérifier l'intégrité, le catalogue des versions et l'absence de suppression de blocs encore référencés. Publier RPO et RTO constatés.

### Analytique explicable

Comparer chaque stratégie sur les mêmes données, avec valeurs nulles, décimaux et clés déséquilibrées. Vérifier les résultats contre une référence, la limitation du disque temporaire et son nettoyage après annulation.

### Accès et sécurité

Vérifier les accès refusés, la révocation en cours de session, la rotation sans interruption, la perte temporaire du gestionnaire de clés et la restauration d'anciennes sauvegardes.

### Exploitation Kubernetes et clients analytiques

Monter de version sous charge, interrompre le déploiement puis reprendre ou restaurer. Perdre une zone conformément au profil de réplication testé. Un utilisateur Python retrouve le rapport produit depuis Java.

### Maps avancées

Refuser les transactions hors partition, vérifier la reprise et mesurer le coût mémoire.

### Extensions candidates

- **Collections optionnelles MultiMap, SortedSet, List, HyperLogLog, BloomFilter et séries temporelles** — Spécifier par type cohérence, marge d'erreur, limites et récupération.
- **Échanges analytiques Arrow vectorisés, adaptation des plans, connecteurs Iceberg et Delta Lake, accès BI et passerelle S3** — Comparaison au chemin standard et matrice des opérations compatibles.
- **Clients .NET, TypeScript et Go, intégration Terraform, puis Rust selon demande** — Suite de conformité commune du protocole et test de bascule.
- **Extensions de stockage FUSE et erasure coding, sous réserve de mesures** — Tester perte de blocs, reconstruction, performances et sémantique du montage.
- **Adaptateur RESP limité et collections vectorielles optionnelles** — Publier le sous-ensemble supporté et des mesures sur cas métier.

## Scénarios historiques

Ces fiches conservent les procédures des anciens jalons et les références aux bancs existants.

### Banc de pannes

- [x] Cinq nœuds Docker et vérification des historiques HTTP.

### Mesures de performance

- [x] Benchmarks JMH de la map, des sérialiseurs, des fichiers et du calcul.

### Validation de la 1.1.0

1. Sur trois membres, utiliser un jeu synthétique d’un million de villes et classer
   les dix premières par nombre de commandes sans rapatrier tous les totaux. Comparer
   au résultat Java local et vérifier la compatibilité des clients v1. Voir les
   [exemples et tests Dataset](CALCUL-AUTONOME.md#api-dataset-en-v11).
2. Depuis une autre JVM, retrouver le classement terminé par son identifiant.
   Sur une seconde exécution, demander l’annulation pendant le calcul et vérifier
   que toutes les consoles affichent le même état final.
3. Reproduire deux réseaux isolés avec un membre commun. Les trois membres se
   découvrent. Le diagnostic doit identifier les deux sens de communication bloqués
   entre les sites et signaler la reprise des copies après rétablissement du chemin.
4. Sur une clé déséquilibrée, retrouver dans la console le plan, les tentatives et les
   partitions lentes, y compris après la fin du calcul.
5. Dépasser séparément les plafonds de lignes et d’octets. Vérifier que le client
   signale chaque dépassement et libère les ressources en fin de parcours, sur erreur
   et après un arrêt anticipé.
6. Reproduire les mesures de débit des verrous en inversant l’ordre de passage.
   Comparer les débits et les latences.
7. Vérifier la configuration Spring Boot par défaut, le remplacement par une instance
   applicative et deux ouvertures et fermetures successives du contexte. Confirmer
   que le cœur reste indépendant de Spring.
8. Qualifier le contenu final sur le
   [banc de charge](../legio-stress/README.md#avant-une-publication).

### Maintenance sous charge

Lancer quatre serveurs et une console lite. Évacuer un
serveur sous écritures, l’arrêter après confirmation, puis vérifier depuis la console
les valeurs acquittées, les fichiers et la redondance sur les trois autres serveurs.
Réintégrer le membre. Rejouer avec perte d’une destination pendant la copie,
déconnexion de l’opérateur et capacité insuffisante. Vérifier le refus de l’arrêt
et la reprise sans perte de données.

### Validation de la 1.2

Rejouer [l’ajout d’un quatrième membre avec 5 Go](../scripts/performance/REDISTRIBUTION.md).
Après retour à `SAFE`, retrouver l’arrivée du membre et la durée de redistribution.
Comparer les latences avant, pendant et après, en séparant les partitions qui
gardent leur primaire de celles qui en changent. Vérifier également l’affichage
lorsqu’un membre ne répond plus. Mesurer le coût de la collecte avec et sans
console ouverte.
