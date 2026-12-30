# Journal des versions

## 0.9.0

Première bêta publique de Legio, une grille de données et de calcul distribuée pour la JVM.
Les API et les formats de stockage et d’échange peuvent encore évoluer. Utilisez la même
version pour les membres du cluster, les clients et la console.

### Essayer Legio

- **Java.** Avec le JDK 25, ajoutez `io.fginc.legio:legio:0.9.0` pour rejoindre le cluster.
  Pour accéder au serveur par HTTP depuis Java 17 ou plus récent, utilisez
  `io.fginc.legio:legio-nuntius:0.9.0`. Les modules sont disponibles sur le
  [dépôt Maven public](https://maven.getlegio.dev/io/fginc/legio/legio-nuntius/maven-metadata.xml) et sur GitHub Packages.
- **Serveur et console.** Les images `ghcr.io/fg1nc/legio:0.9.0` et
  `ghcr.io/fg1nc/legio-console:0.9.0` ciblent Linux amd64 et arm64. Le chart Helm
  permet de déployer le serveur sur Kubernetes.
- **Archives.** Les fichiers de la version comprennent la CLI native, les distributions
  du serveur et de la console, le client Python `legio_client-0.9.0` et le chart Helm.
  Vérifiez les fichiers avec `SHA256SUMS`. Le fichier `SOURCE` indique le tag et le commit.

### Données et calcul

- **Maps distribuées.** Legio répartit les partitions entre les membres et réplique les entrées.
  Lorsque la topologie est déclarée, le placement tient compte des hôtes, des racks et des zones.
  La persistance facultative permet de reprendre les données après un arrêt complet.
- **Reprise.** Si toutes les copies d’une partition persistante manquent au redémarrage,
  le cluster refuse les accès à cette partition jusqu’au retour d’une copie ou à
  l’acceptation explicite de la perte. Après une longue pause, un membre suspend les
  écritures pendant `callTimeout`. Ce délai vaut 5 s par défaut et doit atteindre au moins 1 ms.
- **JCache.** Le gestionnaire réserve le nom pendant `destroyCache`. Si une écriture de
  chargement reste engagée à la fin du délai de fermeture, `destroyCache` lève une
  `CacheException` sans vider la map. Attendez la fin de l’écriture avant de réessayer.
- **Partage du cluster.** Les applications peuvent répartir les créneaux de calcul par priorité
  et par quota. Ces quotas s’adressent à des applications de confiance. `SubmissionQueue`
  permet de différer les tâches et de limiter le débit de soumission.
- **Lots et simulations.** Les membres libres peuvent reprendre les plages disponibles.
  `PhaseBarrier` attend les contributions distinctes. `SimulationSeed` dérive les graines
  par indice et `BatchReduction` rassemble les résultats dans l’ordre des indices.
  La spéculation est désactivée par défaut. Réservez `Datasets.forPureFunctions()` aux
  traitements déterministes sans effet externe.
- **Suivi des calculs.** Chaque exécution de `ClusterJobs` garde son UUID lors des reprises.
  Les extensions peuvent suivre ses événements avec `ServerExtension.executionAudit()`.
  En cas d’échec, `ClusterJobs.result` lève une `JobFailedException`, la route HTTP
  `result` répond 409 et `legio job result` renvoie le code de sortie 6.
