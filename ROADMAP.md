# Feuille de route de Legio

La [version 0.9.0](CHANGELOG.md#090) est la première bêta publique.
Le [journal des versions](CHANGELOG.md) décrit les fonctions livrées.
Le [jalon 0.9.0](https://github.com/fg1nc/legio/milestone/1) regroupe aussi les travaux
encore ouverts sur le [partage du cluster](https://github.com/fg1nc/legio/issues/1)
et la qualification de la bêta.

## Prochaines versions

Les numéros indiquent l’ordre envisagé. Le périmètre et les dates peuvent évoluer.
Chaque version renvoie à son jalon GitHub, où les issues indiquent l’avancement.

| Version | Objectif |
| --- | --- |
| [0.10.0](https://github.com/fg1nc/legio/milestone/2) | [Reprendre les workflows interrompus](https://github.com/fg1nc/legio/issues/2), [unifier les API des maps](https://github.com/fg1nc/legio/issues/97) et enrichir les [collections](https://github.com/fg1nc/legio/issues/106) et [objets distribués](https://github.com/fg1nc/legio/issues/117). |
| [0.11.0](https://github.com/fg1nc/legio/milestone/3) | Traiter les modifications des maps en continu et reprendre un flux à partir d’un point de sauvegarde. |
| [0.12.0](https://github.com/fg1nc/legio/milestone/4) | Sauvegarder les maps sans interrompre les écritures et restaurer les arborescences de fichiers. |
| [0.13.0](https://github.com/fg1nc/legio/milestone/5) | Expliquer les plans SQL et traiter des jeux de données qui dépassent la mémoire d’un membre. |
| [0.14.0](https://github.com/fg1nc/legio/milestone/6) | Connecter les utilisateurs avec OIDC, gérer la rotation des clés et signer les artefacts. |
| [0.15.0](https://github.com/fg1nc/legio/milestone/7) | Orchestrer les mises à jour Kubernetes et exploiter les résultats Java dans Python et Jupyter. |
| [0.16.0](https://github.com/fg1nc/legio/milestone/8) | Ajouter aux maps les quotas, les index composites, la compression adaptative et les opérations atomiques par affinité. |

## Extensions à l’étude

Le [suivi des extensions](https://github.com/fg1nc/legio/issues/9) regroupe les pistes
à évaluer séparément avant de les inscrire au programme de livraison.

| Jalon indicatif | Étude |
| --- | --- |
| [1.2.0](https://github.com/fg1nc/legio/milestone/9) | Collections optionnelles, filtres de Bloom et séries temporelles. |
| [1.3.0](https://github.com/fg1nc/legio/milestone/10) | Échanges analytiques avec Arrow, Iceberg et Delta Lake. |
| [1.4.0](https://github.com/fg1nc/legio/milestone/11) | Clients .NET, TypeScript et Go, intégration Terraform. |
| [1.5.0](https://github.com/fg1nc/legio/milestone/12) | Montage FUSE et stockage avec codes d’effacement. |
| [1.6.0](https://github.com/fg1nc/legio/milestone/13) | Adaptateur RESP et collections vectorielles. |
