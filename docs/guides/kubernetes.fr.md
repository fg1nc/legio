[Guide de Legio](../README.fr.md) / Kubernetes · [English](kubernetes.md)

<!-- À garder synchronisé avec kubernetes.md. -->

# Vérifier la reprise sous Kubernetes

Le [scénario de qualification](../../scripts/qualification/kubernetes.py) lance un cluster kind
jetable dans Docker. Il installe deux releases du [chart Helm](../../charts/legio/README.fr.md)
et compare les valeurs de 40 commandes avant et après chaque incident. Il réduit le nombre de
partitions à 17 et configure la map persistante `orders` avec une copie de secours et
`persistence.sync=always`.

## Lancer le scénario

Prévoyez Docker, un JDK 25, Python 3.10 ou plus récent, kind, kubectl et Helm. Depuis la racine
du dépôt, construisez l’image locale du commit à vérifier avant chaque exécution.

```bash
git rev-parse HEAD
./gradlew :legio-server:jibDockerBuild
python3 scripts/qualification/kubernetes.py
```

Le test affiche l’empreinte de l’image, crée un cluster de nom aléatoire avec son propre
`KUBECONFIG` temporaire et charge l’image directement dans le nœud. Les pods utilisent
`imagePullPolicy: Never`. Aucun registre de destination n’est requis. Les requêtes HTTP
passent par un port local attribué par kubectl sur `127.0.0.1`.

Le chart déclare Kubernetes 1.25 ou plus récent. Le premier essai de reprise avec le chart 0.1.3 a utilisé
kind 0.30.0 avec `kindest/node:v1.34.0`, kubectl 1.34.0 et Helm 4.3.3.
Pour choisir une autre image du nœud, utilisez `--node-image`. Sur une machine ARM, vérifiez que
Docker peut exécuter l’image serveur amd64. La machine doit pouvoir héberger sept pods applicatifs
de 512 Mio et le plan de contrôle. Le script supprime son cluster à la fin, même en cas d’échec
d’un contrôle. Après une interruption forcée, vérifiez le nom imprimé par kind avant de supprimer
le cluster de test éventuel.

## Lire les résultats

| Étape | Contrôle |
| --- | --- |
| Installation | Trois membres vivants, six volumes liés, sondes `UP` et `SAFE`, maps en phase `SERVING` sans partition perdue |
| Limite applicative | Une écriture de 2 Mio au-delà de `files.maxBytes=1m` renvoie HTTP 507 et préserve le fichier précédent |
| Départ d’un pod | Lecture sur un autre membre pendant le remplacement puis relecture depuis le pod recréé avec les mêmes volumes |
| Perte de volumes | Réduction contrôlée à deux membres, suppression des deux PVC de l’ordinal retiré dans le cluster jetable, retour à trois avec de nouveaux volumes et relecture des commandes et du fichier |
| Arrêt complet | Réduction à zéro puis retour à trois avec les mêmes PVC. Les commandes de la map persistante reviennent |
| Mise à jour et retour arrière | Changement d’une option JVM, `helm rollback` vers la révision 1, vérification des données et des volumes avec la même image |
| Restauration | Export hors des pods, contrôle SHA-256 du manifeste et des 17 partitions après recopie, restauration sur une deuxième installation vide puis relecture depuis un autre pod et après arrêt complet de la cible |
| Saturation du système de fichiers | Un pod indépendant tente d’écrire 3 Mio dans un `tmpfs` de 2 Mio. Il doit refuser le remplacement, relire la version précédente et accepter une petite écriture |

Sur le stockage local de kind, la capacité annoncée par le PVC ne borne pas nécessairement les
écritures. Le test de saturation utilise donc un système de fichiers en mémoire dont il vérifie
la taille avant l’essai. Sur le candidat testé, la saturation du système de fichiers renvoie
HTTP 500. La limite applicative renvoie HTTP 507.

Le scénario a un seul nœud Kubernetes. Il vérifie le remplacement de pods et de volumes,
mais ne couvre ni une panne de machine, ni la perte simultanée de toutes les copies, ni les
caractéristiques d’un pilote CSI de production. Vérifiez séparément la répartition des copies
entre hôtes et zones. Un rapport `SAFE` peut aussi indiquer `placement.degraded=true`.

## Préparer une opération réelle

- **Avant un arrêt complet**, copiez les fichiers à conserver sur un support externe.
  La persistance des blocs ne conserve pas les chemins de l’arborescence. Une sauvegarde de maps
  ne copie pas ces fichiers.
- **Avant une restauration**, contrôlez l’archive et conservez l’original. Le scénario utilise
  `kubectl exec` avec `tar` lancé depuis le répertoire de sauvegarde. Sur l’environnement ARM
  avec l’image amd64, un essai de `kubectl cp` a laissé la destination absente. Contrôlez toujours
  le nombre de fichiers, les empreintes puis les valeurs métier sur une cible vide.
- **À image constante**, attendez que tous les membres soient prêts et que `/info` montre la
  redondance attendue. Appliquez le changement de configuration, surveillez `kubectl rollout status`
  puis vérifiez de nouveau les valeurs. En cas d’écart, suspendez les écritures et revenez à la
  révision Helm vérifiée. Le retour arrière de Helm ne remet pas les données à leur état antérieur.
- **En cas de changement de version**, conservez une seule version de Legio par cluster. Les [formats avant la première livraison](../ARCHITECTURE.fr.md#formats-et-versions)
  ne garantissent pas la compatibilité des messages ni des données sur disque. Préparez une
  installation isolée à la nouvelle version, vérifiez votre export puis l’import applicatif sur
  des volumes neufs. Arrêtez les écritures pendant la synchronisation finale. Basculez le trafic
  après comparaison des clés et valeurs. Gardez les anciens volumes avec leur image d’origine.
  Pour revenir en arrière, réconciliez les écritures plus récentes avant de rediriger le trafic
  vers cette installation.

[Persistance et restauration](persistence.fr.md) · [Diagnostic](operations.fr.md)
