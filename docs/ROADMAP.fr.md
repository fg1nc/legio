<!-- À garder synchronisé avec ROADMAP.md. -->

# Feuille de route de Legio

[English](ROADMAP.md)

La [version 0.10.0](CHANGELOG.fr.md#0100) est la deuxième bêta publique.
Le [journal des versions](CHANGELOG.fr.md) décrit les fonctions livrées.
Le [jalon 0.10.0](https://github.com/fg1nc/legio/milestone/2) regroupe ses travaux.

## Prochaines versions

Les numéros indiquent l’ordre envisagé. Le périmètre et les dates peuvent évoluer.
Chaque version renvoie à son jalon GitHub, où les issues indiquent l’avancement.

| Version | Objectif |
| --- | --- |
| [0.11.0](https://github.com/fg1nc/legio/milestone/3) | Traiter les modifications des maps en continu, reprendre un flux à partir d’un point de sauvegarde, décrire un workflow dans un [fichier YAML](https://github.com/fg1nc/legio/issues/241), consulter l’historique des workflows et [lire et écrire par JDBC](https://github.com/fg1nc/legio/issues/248). |
| [0.12.0](https://github.com/fg1nc/legio/milestone/4) | Sauvegarder les maps sans interrompre les écritures et restaurer les arborescences de fichiers. |
| [0.13.0](https://github.com/fg1nc/legio/milestone/5) | Expliquer les plans SQL et traiter des jeux de données qui dépassent la mémoire d’un membre. |
| [0.14.0](https://github.com/fg1nc/legio/milestone/6) | Connecter les utilisateurs avec OIDC, gérer la rotation des clés et signer les artefacts. |
| [0.15.0](https://github.com/fg1nc/legio/milestone/7) | Orchestrer les mises à jour Kubernetes et exploiter les résultats Java dans Python et Jupyter. |
| [0.16.0](https://github.com/fg1nc/legio/milestone/8) | Ajouter aux maps les quotas, les index composites, la compression adaptative et les opérations atomiques par affinité. |

## JDBC et traitement continu

La [0.11.0](https://github.com/fg1nc/legio/issues/248) introduit le [pilote JDBC Java 17](../legio-jdbc/README.fr.md).
Les maps existantes publiées ou découvertes restent en lecture seule. Les [tables gérées](../legio-jdbc-server/README.fr.md)
acceptent les écritures par clé et les lots lorsque le serveur les autorise.
Les [plans SQL et les vues](https://github.com/fg1nc/legio/issues/19) restent prévus en 0.13.0.

Le [suivi des mutations](https://github.com/fg1nc/legio/issues/3) relie les tables et les maps aux flux.
Le [banc JDBC et CDC](guides/jdbc-cdc-bench.fr.md) mesure les écritures et vérifie la reprise après la perte
du membre chargé de la capture. La console permet de [diagnostiquer le retard](../legio-server/README.fr.md#flux-continus-et-retard-cdc).

## Workflows

Depuis la 0.10.0, un [workflow Java](guides/workflows.fr.md) peut enchaîner des étapes Batch,
Dataset et export, puis reprendre après une panne. La 0.11.0 vise le
[suivi des exécutions](https://github.com/fg1nc/legio/issues/14) dans la console et par API.
Un opérateur pourra comparer deux exécutions et revoir un incident sans relancer le calcul.
Un lecteur interrompu devra pouvoir reprendre la collecte dans la fenêtre de conservation locale.

La suite du [programme Workflow](https://github.com/fg1nc/legio/issues/2) reste sans version cible.
Après le fichier YAML de la 0.11.0 viendront les
[étapes SQL](https://github.com/fg1nc/legio/issues/242), puis
[l’éditeur](https://github.com/fg1nc/legio/issues/243).
La [planification](https://github.com/fg1nc/legio/issues/244) peut avancer en parallèle dès les workflows Java.
Sur un seul cluster, les [alertes et webhooks](https://github.com/fg1nc/legio/issues/31) signaleront
un échec ou un dépassement de seuil. Le [diagnostic local](https://github.com/fg1nc/legio/issues/54)
complétera les pages de suivi par des profils de performance.

## Extensions à l’étude

Le [suivi des extensions](https://github.com/fg1nc/legio/issues/9) regroupe les pistes
à évaluer séparément avant de les inscrire au programme de livraison.

| Jalon indicatif | Étude |
| --- | --- |
| [1.2.0](https://github.com/fg1nc/legio/milestone/9) | Collections optionnelles, filtres de Bloom et séries temporelles. |
| [1.3.0](https://github.com/fg1nc/legio/milestone/10) | Échanges analytiques avec Arrow, Iceberg et Delta Lake. |
| [1.4.0](https://github.com/fg1nc/legio/milestone/11) | Clients .NET, TypeScript et Go, intégration Terraform. |
| [1.5.0](https://github.com/fg1nc/legio/milestone/12) | Montage FUSE et stockage avec codes d’effacement. |
| [1.6.0](https://github.com/fg1nc/legio/milestone/13) | Étude d’un adaptateur RESP limité. |
