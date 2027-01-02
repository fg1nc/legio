<!-- À garder synchronisé avec README.md. -->

# Chart Helm `legio`

[English](README.md)

Déploie un cluster Legio dans Kubernetes : des pods `legio-server` (membres de données) qui se
trouvent seuls, répliquent les données entre eux et exposent l'API HTTP de `legio-server`.

## Installer

Le cluster doit pouvoir lire l’image publiée par Jib. Sans secret de cluster ni TLS,
les pods refusent de démarrer. Les commandes ci-dessous créent un secret partagé par les membres.

Depuis la racine du dépôt, adaptez `image` à votre registre. Le tag identifie le commit compilé.

```bash
image=registry.example.com/legio-server
tag=$(git rev-parse --short HEAD)
./gradlew :legio-server:jib --image="$image:$tag"
kubectl create secret generic legio-cluster --from-literal=secret="$(openssl rand -base64 32)"
helm install grid charts/legio \
  --set image.repository="$image" --set-string image.tag="$tag" \
  --set security.clusterSecret.secretName=legio-cluster
kubectl rollout status statefulset/grid-legio
```

Les notes affichées après l'installation donnent l'adresse de l'API et les variables pour qu'une
application embarquée rejoigne le cluster.

```bash
kubectl port-forward service/grid-legio 8080:8080
curl localhost:8080/members
curl -X PUT --data monde localhost:8080/maps/demo/bonjour
curl localhost:8080/maps/demo/bonjour
```

## Ce que le chart crée

| Ressource | Nom | Rôle |
|---|---|---|
| StatefulSet | `<release>-legio` | Pods aux noms stables (`grid-legio-0`, `-1`…), démarrés en parallèle (`podManagementPolicy: Parallel`) |
| Service headless | `<release>-legio-headless` | Découverte : le nom résout vers l'IP de **chaque** pod, prêt ou non (`publishNotReadyAddresses`) ; c'est le `LEGIO_SEEDS` de chaque nœud |
| Service | `<release>-legio` | API HTTP (`/maps`, `/members`, `/health`), répartie sur les pods prêts |
| PodDisruptionBudget | `<release>-legio` | Un drain de nœud ne retire qu'un pod à la fois (`maxUnavailable: 1`) |
| PersistentVolumeClaim | `blocks-<release>-legio-<n>` | Seulement avec `files.store=disk` : un volume par pod pour les blocs des fichiers |
| PersistentVolumeClaim | `maps-<release>-legio-<n>` | Seulement avec `persistence.maps` : un volume par pod pour les journaux des maps persistantes et les sauvegardes |

Chaque pod reçoit :

| Variable | Valeur |
|---|---|
| `LEGIO_CLUSTER_NAME` | `legio.clusterName`, par défaut le nom de la release (deux releases ne fusionnent jamais) |
| `LEGIO_SEEDS` | `<release>-legio-headless.<namespace>.svc.<clusterDomain>:<clusterPort>` |
| `LEGIO_MULTICAST` | `false` (le multicast ne traverse pas le réseau des pods) |
| `LEGIO_PUBLIC_ADDRESS` | IP du pod (downward API `status.podIP`) |
| `LEGIO_PORT`, `LEGIO_HTTP_PORT` | `legio.clusterPort` (5701), `legio.httpPort` (8080) |
| `LEGIO_HTTP_BIND_ADDRESS` | `0.0.0.0` : les sondes et le Service atteignent le pod par son adresse, avec ou sans jeton |
| `LEGIO_HTTP_PROBE_PORT` | `legio.probePort` (8081) : le port des sondes, qui a ses propres connexions |
| `LEGIO_HTTP_ADVERTISE` | `legio.httpAdvertise`, par défaut `<pod>.<release>-legio-headless.<namespace>.svc.<clusterDomain>:<httpPort>` : l'adresse de la console du pod, publiée aux autres membres pour que chaque console renvoie vers les autres |
| `LEGIO_BACKUP_COUNT`, `LEGIO_PARTITION_COUNT` | `legio.backupCount` (1), `legio.partitionCount` (271) |
| `JAVA_TOOL_OPTIONS` | cache DNS de la JVM à `jvm.dnsCacheTtlSeconds` (5 s) + `jvm.extraOptions` |

**Sondes** : `startupProbe` et `livenessProbe` sur `/health/live`, `readinessProbe` sur
`/health/safe/1` (rapport complet et redondance SAFE), jamais refusée en 429 : seules les attentes
de plus de 5 s, comme celle du hook preStop, sont limitées, à 2 à la fois par adresse appelante. Elles passent par
`legio.probePort`, en HTTP simple, avec des connexions séparées de celles des clients de l'API. Aucun
Service ne publie ce port. Avec une image qui ne le connaît pas, mettez `legio.probePort: 0` : les sondes passent alors par
l'API. **Arrêt** : sur SIGTERM, le nœud transmet ses partitions
aux autres avant de sortir ; `terminationGracePeriodSeconds` (60 s) borne ce transfert, à augmenter
avec le volume de données par nœud.

## Changer de version de Legio

Deux versions dont le protocole diffère ne partagent pas un cluster, comme la 0.10.0 et la 0.11.0. Un simple `helm upgrade` vers
l’autre image s’arrête alors au premier pod : il ne démarre pas, et les autres gardent leur version et leurs données. Suivez la
[page de mise à jour](../../docs/guides/upgrade.fr.md#mettre-à-jour), qui supprime d’abord le StatefulSet et garde les volumes.

## Valeurs principales

Toutes les valeurs sont décrites dans [`values.yaml`](values.yaml) et vérifiées par
[`values.schema.json`](values.schema.json) (une clé inconnue sous `legio`, `image`, `service`… est
refusée).

| Valeur | Défaut | Rôle |
|---|---|---|
| `replicaCount` | `3` | Nombre de pods ; au-dessus de `legio.backupCount` |
| `image.repository`, `image.tag` | `legio-server`, `appVersion` | Image `legio-server` |
| `legio.clusterName` | nom de la release | `LEGIO_CLUSTER_NAME` |
| `legio.jmx` | `false` | `true` enregistre les MBeans dans la JVM du pod, sans ouvrir de port JMX distant |
| `legio.ui` | `true` | `false` coupe la console web de tous les pods (`LEGIO_UI`) ; l'API HTTP, `/metrics` et les sondes restent |
| `legio.backupCount` | `1` | Copies de secours de chaque entrée |
| `legio.partitionCount` | `271` | Ne jamais changer sur un cluster en marche |
| `legio.httpAdvertise` | nom DNS stable du pod | URL (`https://legio.example.com/$(LEGIO_POD_NAME)/`) ou `hôte[:port]` de la console de chaque pod, derrière un ingress par exemple ; `$(LEGIO_POD_NAME)` devient le nom du pod. Par défaut, les liens entre consoles ne marchent que depuis l'intérieur du cluster Kubernetes |
| `clusterDomain` | `cluster.local` | Domaine DNS du cluster Kubernetes |
| `resources` | 250m CPU demandés, sans limite ; 1 Gi (requête = limite) | Le tas Java vaut 70 % de la limite mémoire (`-XX:MaxRAMPercentage=70` dans l'image) |
| `jvm.extraOptions` | vide | Options JVM en plus ; ne remplace pas les deux options de l'image. Un ramasse-miettes donné ici (`-XX:+UseZGC`) remplace G1, celui de l'image |
| `extraEnv` | `[]` | Variables d'environnement en plus (objets `EnvVar`) |
| `service.type`, `service.port` | `ClusterIP`, `8080` | Service de l'API HTTP |
| `terminationGracePeriodSeconds` | `60` | Temps laissé au transfert des partitions à l'arrêt |
| `minReadySeconds` | `10` | Pause entre deux pods d'une mise à jour progressive |
| `readinessGates` | `[]` | Conditions supplémentaires posées par un contrôleur externe |
| `podDisruptionBudget.enabled`, `.maxUnavailable` | `true`, `1` | Au plus `legio.backupCount` (sinon le rendu échoue) |
| `podAntiAffinity` | `soft` | `soft` (préférée), `hard` (obligatoire : autant de nœuds que de pods) ou `none` |
| `podAntiAffinityTopologyKey` | `kubernetes.io/hostname` | Par hôte ; `topology.kubernetes.io/zone` pour répartir par zone |
| `affinity` | `{}` | Objet `affinity` complet, remplace le préréglage ci-dessus |
| `topologySpreadConstraints` | `[]` | Contraintes de répartition ; le sélecteur des pods est ajouté s'il manque |
| `topology.enabled` | `true` | Déclare le nœud Kubernetes du pod (`spec.nodeName`) comme hôte (`LEGIO_HOST`) et sa zone (`LEGIO_ZONE`) : les copies d'une partition vont sur des nœuds puis des zones différents, voir [Topologie](#topologie) |
| `topology.zone` | vide | Zone de tous les pods de la release (une release par zone) ; vide : celle du label du pod |
| `topology.zoneLabel` | `true` | Lit la zone dans le label `topology.kubernetes.io/zone` du pod (API descendante, sans RBAC) |
| `nodeSelector`, `tolerations`, `priorityClassName` | vides | Placement des pods |
| `podSecurityContext`, `securityContext` | uid 1000, racine en lecture seule | Voir ci-dessous |
| `files.store` | `memory` | `LEGIO_FILES_STORE` : blocs des fichiers dans le tas (`memory`) ou sur un volume persistant par pod (`disk`), voir [Blocs sur disque](#blocs-sur-disque) |
| `files.dir` | `/var/lib/legio/blocks` | `LEGIO_FILES_DIR` et point de montage du volume (chemin absolu, pas sous `/tmp`) |
| `files.maxBytes` | vide (en mémoire : moitié du tas ; sur disque : sans limite) | `LEGIO_FILES_MAX_BYTES` : octets de blocs au plus par pod (`90g`, `2t`…), dans les deux modes |
| `files.minCopies` | vide (toutes les copies possibles) | `LEGIO_FILES_MIN_COPIES` : copies écrites avant de confirmer un envoi, au plus `LEGIO_BACKUP_COUNT + 1` |
| `files.persistence.size`, `.storageClassName` | `10Gi`, classe par défaut | Volume de chaque pod en mode `disk` |
| `files.persistence.accessModes`, `.annotations` | `[ReadWriteOnce]`, `{}` | Modes d'accès et annotations des PersistentVolumeClaims |
| `offHeap.maps` | `[]` | `LEGIO_OFFHEAP_MAPS` : noms ou préfixes `x*` des maps gardées hors du tas, voir [Maps hors tas](#maps-hors-tas) |
| `offHeap.maxBytes` | vide (**sans limite**) | `LEGIO_OFFHEAP_MAX_BYTES` : mémoire native au plus par pod (`1600m`…), hors du tas : à régler, voir [Maps hors tas](#maps-hors-tas) |
| `persistence.maps` | `[]` | `LEGIO_PERSISTENT_MAPS` : noms ou préfixes `x*` des maps gardées sur disque, voir [Maps persistantes](#maps-persistantes) ; vide : aucune, pas de volume |
| `persistence.sync` | `interval` | `LEGIO_PERSISTENCE_SYNC` : `always`, `interval` (toutes les 100 ms) ou `none` |
| `persistence.recoveryTimeoutSeconds` | `300` | `LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS` (en secondes ici) : attente des autres pods après un arrêt complet |
| `persistence.mountPath` | `/var/lib/legio/persistent` | Point de montage du volume : journaux dans `maps/` (`LEGIO_PERSISTENCE_DIR`), sauvegardes dans `backups/` (`LEGIO_BACKUP_DIR`) |
| `persistence.size`, `.storageClassName`, `.accessModes`, `.annotations` | `10Gi`, classe par défaut, `[ReadWriteOnce]`, `{}` | Volume des maps de chaque pod |

## Maps hors tas

Les maps de `offHeap.maps` gardent leurs entrées en mémoire native, hors du tas Java : le ramasse-
miettes ne les parcourt pas, un pod tient des gigaoctets avec un petit tas et des pauses courtes.
L'image embarque le module `legio-offheap` (Java 25).

> **Attention : sans `offHeap.maxBytes`, cette mémoire n'a pas de limite propre.** Elle ne compte
> pas dans le tas, que l'image fixe à 70 % de `resources.limits.memory` (option de la commande
> `java`, que `jvm.extraOptions` ne remplace pas) : elle doit tenir dans les 30 % restants, avec les
> threads et les tampons. Des maps qui grossissent sans limite font tuer le pod par le noyau
> (`OOMKilled`). Réglez `offHeap.maxBytes` à un cinquième environ de la limite mémoire du pod
> (8 Gio : `1600m`).

```bash
helm install grid charts/legio --set 'offHeap.maps={sessions,cache-*}' \
  --set offHeap.maxBytes=1600m --set resources.limits.memory=8Gi --set resources.requests.memory=8Gi
```

À la limite, une map qui a un `maxSize` évince ses entrées ; les autres refusent l'écriture avec un
message qui le dit.

## Blocs sur disque

> **Avant un arrêt complet**, par exemple une réduction à zéro pod ou une désinstallation,
> copiez les fichiers à conserver hors du cluster. En V1, les métadonnées de l’arborescence
> disparaissent avec le dernier pod. Même si vous conservez tous les volumes de blocs et de
> maps persistantes, les fichiers restent inaccessibles après le redémarrage.

Par défaut, les blocs de 4 Mio des arborescences `LegioFiles.on(legio, ...)` restent dans le tas Java des pods
(et comptent dans `resources.limits.memory`). Avec `files.store=disk`, chaque pod les écrit dans
`files.dir`, sur son propre PersistentVolumeClaim (`volumeClaimTemplate` `blocks`, claim
`blocks-<release>-legio-<n>`). Le chart fixe `LEGIO_NODE_ID` au nom du pod : un pod redémarré ou
déplacé garde son identité **et** retrouve ses blocs, sans les recopier depuis les autres membres.
Sans volume persistant, il garderait son identité mais perdrait ses blocs ; le mode `disk` n'existe
donc qu'avec ce volume.

```bash
helm install grid charts/legio --set files.store=disk \
  --set files.persistence.size=100Gi --set files.persistence.storageClassName=ssd \
  --set files.maxBytes=90g
```

- Gardez `files.maxBytes` sous la taille du volume : au-delà, l'écriture du fichier échoue proprement
  au lieu de remplir le disque. Le volume ne contient que les blocs : les maps restent en mémoire.
- `fsGroup: 1000` (`podSecurityContext`) rend le volume inscriptible par le pod ; la racine reste en
  lecture seule.
- Les claims survivent à `helm uninstall` et à une réduction de `replicaCount` (comportement des
  StatefulSets) : supprimez-les à la main pour libérer les disques,
  `kubectl delete pvc -l app.kubernetes.io/instance=<release>`.
- Kubernetes refuse de modifier les `volumeClaimTemplates` d'un StatefulSet. Pour passer une release
  installée de `memory` à `disk` (ou changer `size`, `storageClassName`) : supprimez le StatefulSet
  sans ses pods (`kubectl delete statefulset <release>-legio --cascade=orphan`), puis
  `helm upgrade` ; remplacez ensuite les pods un par un (`kubectl delete pod`, en attendant qu'il
  redevienne prêt) pour qu'ils prennent leur volume. Agrandir un volume existant passe par ses
  PersistentVolumeClaims (`kubectl edit pvc`, si la StorageClass le permet).
- Réglages avancés (`LEGIO_FILES_SYNC`, `LEGIO_FILES_SCRUB_RATE`) : par `extraEnv`, voir le
  [guide de référence](../../docs/reference/files.fr.md#blocs-sur-disque).

## Reprendre un lot sur un autre pod

Désignez trois pods comme votants fixes. Un autre pod peut alors
[terminer un lot](../../legio-batch/README.fr.md#reprendre-un-lot-sur-un-autre-coordinateur) dont le coordinateur a disparu.

```yaml
extraEnv:
  - name: LEGIO_CP_VOTERS
    value: grid-legio-0,grid-legio-1,grid-legio-2
```

Remplacez `grid` par le nom de votre release. Gardez toujours ces trois pods. Une application qui rejoint
le cluster comme membre déclare la même liste.

## Maps persistantes

Avec `persistence.maps`, chaque pod journalise ses copies des maps nommées sur son propre
PersistentVolumeClaim (`volumeClaimTemplate` `maps`, claim `maps-<release>-legio-<n>`), sous son nom
de pod (`LEGIO_NODE_ID`). Un pod redémarré retrouve ses copies ; après l'arrêt de tous les pods
(suppression de la release, panne du cluster Kubernetes), chaque pod attend ceux avec qui il
tournait, au plus `persistence.recoveryTimeoutSeconds`, puis les maps persistantes sont servies sans
perte d'écriture confirmée. Les pods démarrent en parallèle (`podManagementPolicy: Parallel`) : ils
se retrouvent sans attendre `pod-0`.

```bash
helm install grid charts/legio --set 'persistence.maps={orders,session-*}' \
  --set persistence.size=50Gi --set persistence.storageClassName=ssd
```

- **Pendant l'attente**, un pod n'est pas prêt et ne sert aucune partition. `GET /cluster/persistence`
  dit qui il attend ; si des pods ne reviennent jamais, les partitions dont toutes les copies étaient
  sur eux restent indisponibles jusqu'à `POST /cluster/persistence/accept-loss`.
- **Sauvegarde** : `legio backup nightly` (ou `POST /cluster/persistence/backup?name=nightly`, jeton
  opérateur) écrit une copie cohérente de toutes les maps persistantes dans `backups/nightly` du
  volume **du pod interrogé**. Le cluster refuse les écritures pendant la copie en mode
  `PASSIVE`. Conservez cette sauvegarde hors du cluster.
- **Restauration**. Copiez le dossier sur le pod cible puis envoyez `legio restore nightly` à
  ce même pod. Il faut le même nombre de partitions, des maps persistantes correspondantes et
  les mêmes clés pour les maps chiffrées. La restauration fusionne les entrées. Pour retrouver
  exactement la sauvegarde, partez d’une installation vide.
- Les claims survivent à `helm uninstall` : une release réinstallée sous le même nom retrouve ses
  maps. Pour repartir de zéro, supprimez les claims `maps-*`. Comme pour `files.store=disk`, ajouter
  ou modifier ce volume sur une release installée passe par `kubectl delete statefulset
  <release>-legio --cascade=orphan`, `helm upgrade`, puis le remplacement des pods un par un.

### Transférer une sauvegarde entre deux releases

Dans le namespace courant, après une sauvegarde sur `source-legio-0`, exportez l’archive
dans un répertoire local privé et vide. Sur `target-legio-0`, créez un dossier neuf puis
comparez les empreintes des fichiers avant de déclencher la restauration. Utilisez uniquement
une archive issue de votre propre sauvegarde et conservée sur un support de confiance.

```bash
set -eu
umask 077
kubectl exec source-legio-0 -- sh -ec 'cd /var/lib/legio/persistent/backups/nightly && sha256sum *' >source.sha256
kubectl exec source-legio-0 -- sh -ec 'cd /var/lib/legio/persistent/backups/nightly && tar cf - .' >nightly.tar
kubectl exec -i target-legio-0 -- sh -ec '
  umask 077
  mkdir -p /var/lib/legio/persistent/backups
  cd /var/lib/legio/persistent/backups
  mkdir nightly
  cd nightly
  tar xf -
  sha256sum *
' <nightly.tar >target.sha256
cmp source.sha256 target.sha256
```

Le [scénario Kubernetes](../../docs/guides/kubernetes.fr.md) vérifie aussi le contenu de la map
sur un autre pod après restauration.

## Topologie

Chaque pod déclare son hôte, le nœud Kubernetes qui l'exécute (`spec.nodeName` par l'API
descendante), et sa zone. Legio place alors les copies d'une partition sur des nœuds différents,
puis des zones différentes : la perte d'un nœud ou d'une zone entière n'emporte qu'une copie de
chaque partition, si `legio.backupCount` vaut au moins 1 et qu'il y a assez de nœuds et de zones.

- **Zone.** L'API descendante ne lit pas les labels du nœud, et les lire depuis le pod demanderait
  un droit RBAC sur les nœuds. Le chart lit donc le label `topology.kubernetes.io/zone` **du pod** :
  Kubernetes l'y recopie depuis le nœud avec la fonction `PodTopologyLabelsAdmission` (1.33 et
  suivantes). Sans elle, le label manque, la zone reste non déclarée et les copies vont seulement
  sur des nœuds différents. Autres choix : `topology.zone` (une release par zone, avec un
  `nodeSelector` sur la zone), ou `LEGIO_ZONE` par `extraEnv`.
- Pour que des nœuds différents existent, gardez `podAntiAffinity` (`soft` par défaut) et, pour les
  zones, une contrainte `topologySpreadConstraints` sur `topology.kubernetes.io/zone`.
- `GET /info` (`placement`), la console web (carte « Topologie ») et les métriques
  `legio_placement_*` disent si le placement suit la topologie, et combien de partitions ont deux
  copies sur un même nœud ou une même zone (pas assez de zones ou de nœuds).
- **Mise à jour.** Le placement ne suit la topologie qu'une fois **tous** les pods déclarés : pendant
  la mise à jour progressive qui l'ajoute, les nouveaux pods calculent la même table que les anciens.
  Au remplacement du dernier pod, les copies de secours se réorganisent une fois (les primaires ne
  bougent pas).

## Sécurité

Les pods tournent en uid/gid 1000 (`runAsNonRoot`), sans élévation de privilèges, sans aucune
capability, avec le profil seccomp `RuntimeDefault` et un système de fichiers racine en lecture
seule ; `/tmp` est un `emptyDir` (`tmpSizeLimit`, 64 Mi). Aucun jeton de ServiceAccount n'est
monté : `legio-server` n'appelle pas l'API Kubernetes. Vérifié avec l'image Jib sous Docker
(`--read-only --tmpfs /tmp --user 1000:1000 --cap-drop ALL`) : démarrage, écriture, lecture, arrêt propre.

Par défaut, le chart tire au hasard un secret de cluster (48 caractères) dans le Secret
`<release>-legio-cluster-secret`, gardé d'une mise à jour à l'autre et par `helm uninstall`
(`helm.sh/resource-policy: keep`) : seuls les pods qui le lisent rejoignent le cluster. Sans secret
de cluster ni TLS, les pods refuseraient de démarrer : le chart le refuse d'emblée, sauf
`security.insecure=true`. Le trafic entre nœuds reste en clair tant que TLS n'est pas activé. Chaque
secret est monté en fichier sous `/etc/legio/secrets` (lisible par le groupe 1000 seulement) et
désigné par une variable `LEGIO_*_FILE` : aucun secret n'est dans l'environnement du conteneur. Les
valeurs `security.*` activent, à partir de Secrets existants :

| Valeur | Défaut | Rôle |
|---|---|---|
| `security.insecure` | `false` | `true` : démarre sans secret ni TLS (`LEGIO_INSECURE`). **Tout hôte qui atteint le port de cluster peut alors rejoindre le cluster et exécuter du code dans les pods.** Réseau de confiance seulement |
| `security.tls.enabled`, `.secretName` | `false`, vide | mTLS 1.3 entre nœuds : le Secret est monté en lecture seule dans `/etc/legio/tls` |
| `security.tls.format` | `pkcs12` | Contenu du Secret : `pkcs12` (magasins) ou `pem` (fichiers de [cert-manager](#certificats-de-cert-manager)). Les clés de l'autre format sont ignorées |
| `security.tls.keyStoreKey`, `.trustStoreKey`, `.passwordKey` | `keystore.p12`, `truststore.p12`, `password` | Avec `pkcs12`, clés du Secret : magasins et leur mot de passe |
| `security.tls.certificateKey`, `.privateKeyKey`, `.caKey` | `tls.crt`, `tls.key`, `ca.crt` | Avec `pem`, clés du Secret : certificat et sa chaîne, clé privée non chiffrée, autorités |
| `security.tls.peerVerification` | `ca` | `ca` : tout certificat signé par l'autorité du cluster ; `hostname` : chaque pod est annoncé par son nom DNS `<pod>.<service headless>.<namespace>.svc.<domaine>`, que son certificat doit porter |
| `security.tls.http` | `true` | API HTTP en HTTPS avec le même certificat ; les sondes restent en HTTP simple sur leur port, et passent en HTTPS avec `legio.probePort: 0` |
| `security.clusterSecret.secretName`, `.key` | vide, `secret` | `LEGIO_CLUSTER_SECRET` : un pod sans ce secret ne rejoint pas le cluster |
| `security.clusterSecret.generate` | `true` | Sans `secretName`, le chart crée le Secret du secret de cluster ; `false` : aucun secret |
| `security.allowTokensOverPlainHttp` | `false` | Le chart refuse des jetons HTTP sans `security.tls.enabled` et `security.tls.http` ; `true` quand TLS s'arrête avant les pods (ingress, maillage) |
| `service.allowUnauthenticated` | `false` | Le chart refuse `service.type` `NodePort` ou `LoadBalancer` sans jeton HTTP ; `true` pour l'accepter |
| `networkPolicy.enabled`, `.clusterFrom`, `.httpFrom` | `false`, `[]`, `[]` | NetworkPolicy : port de cluster ouvert aux seuls pods de la release et à `clusterFrom` (membres lite des applications), port HTTP à `httpFrom` (à tous si vide). Une liste dans `httpFrom` suffit à la créer, même sans `enabled` : donnez alors aussi les membres lite dans `clusterFrom` et Prometheus dans `httpFrom`. Le port des sondes n'y figure pas : le kubelet atteint les pods de son nœud sans règle. Le Service headless ne publie que le port de cluster |
| `security.httpToken.secretName`, `.key` | vide, `token` | `LEGIO_HTTP_TOKEN` donne tous les droits à l’opérateur. Une clé vide dans le Secret arrête le pod au démarrage : l'API n'est jamais servie sans jeton quand le chart en attend un |
| `security.httpClients.secretName`, `.key` | vide, `clients` | `LEGIO_HTTP_CLIENTS` contient les identités, jetons et droits (maps, lots, métriques) ; vide, même refus |
| `legio.httpAllowedHosts` | `[]` | Sans jeton HTTP : noms d'hôte acceptés en plus des adresses IP, de `localhost`, des noms du pod et du Service client (`LEGIO_HTTP_ALLOWED_HOSTS`), par exemple celui d'un ingress |

Pour limiter chaque client aux maps autorisées, préparez un fichier local au format
[`LEGIO_HTTP_CLIENTS`](../../docs/reference/security.fr.md#sécurité), une ligne par client. Stockez-le dans
un Secret distinct. Utilisez HTTPS pour protéger les jetons en transit.

```bash
kubectl create secret generic legio-clients --from-file=clients=./clients.txt
helm upgrade grid charts/legio --reset-then-reuse-values --set security.httpClients.secretName=legio-clients
```

Le chart référence le Secret existant. Après rotation, redémarrez les pods avec
`kubectl rollout restart statefulset/grid-legio` pour relire les variables d’environnement.

### Chiffrement et secret de cluster

```bash
kubectl create secret generic legio-tls --from-file=keystore.p12 --from-file=truststore.p12 --from-literal=password=...
kubectl create secret generic legio-cluster --from-literal=secret="$(openssl rand -base64 32)"
helm install grid charts/legio --set security.tls.enabled=true --set security.tls.secretName=legio-tls \
  --set security.clusterSecret.secretName=legio-cluster
```

**Renouveler les certificats.** Mettez à jour le Secret, sans redémarrer les pods. Kubernetes copie la
nouvelle version dans chaque pod en une à deux minutes environ, puis chaque nœud la relit dans la minute. Gardez le même mot de
passe : il est lu au démarrage du pod.

```bash
kubectl create secret generic legio-tls --from-file=keystore.p12 --from-file=truststore.p12 --from-literal=password=... \
  --dry-run=client -o yaml | kubectl apply -f -
```

Pour changer d'autorité ou retirer une clé compromise, suivez [les étapes de la référence](../../docs/reference/security.fr.md#renouveler-les-certificats).

#### Certificats de cert-manager

`security.tls.format=pem` lit directement le Secret que cert-manager remplit (`tls.crt`, `tls.key`, `ca.crt`), et
suit ses renouvellements sans intervention. Cet exemple crée une autorité réservée au cluster `grid` :

```yaml
apiVersion: cert-manager.io/v1
kind: Issuer
metadata: {name: legio-selfsigned}
spec:
  selfSigned: {}
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata: {name: legio-ca}
spec:
  isCA: true
  commonName: legio-ca
  secretName: legio-ca
  duration: 87600h                    # dix ans : voir le changement d'autorité plus bas
  privateKey: {algorithm: ECDSA, size: 256, rotationPolicy: Never}
  issuerRef: {name: legio-selfsigned, kind: Issuer}
---
apiVersion: cert-manager.io/v1
kind: Issuer
metadata: {name: legio-ca}
spec:
  ca: {secretName: legio-ca}
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata: {name: legio-tls}
spec:
  secretName: legio-tls
  commonName: legio
  dnsNames:
    - grid-legio.default.svc.cluster.local
    - "*.grid-legio-headless.default.svc.cluster.local"
  usages: [digital signature, key encipherment, server auth, client auth]
  issuerRef: {name: legio-ca, kind: Issuer}
```

```bash
helm install grid charts/legio --set security.tls.enabled=true --set security.tls.secretName=legio-tls \
  --set security.tls.format=pem
```

- Chaque nœud est serveur et client : si vous donnez `usages`, gardez `server auth` **et** `client auth`.
- Le format de clé par défaut de cert-manager (`PKCS1`) convient, `PKCS8` aussi.
- Il faut un émetteur qui écrit `ca.crt`. Un émetteur ACME (Let's Encrypt) ne l'écrit pas, et une autorité
  publique ne convient pas aux liaisons entre nœuds.
- **Changer d'autorité.** cert-manager remplace `ca.crt` d'un coup, sans période où les deux autorités sont acceptées.
  Tant que tous les pods n'ont pas relu le Secret, une à trois minutes environ, les anciens et les nouveaux ne
  peuvent pas ouvrir de nouvelle liaison entre eux. Les liaisons ouvertes restent en place, mais n'y redémarrez pas de pod.
  Pour l'éviter, préparez un Secret dont `ca.crt` contient les deux autorités et suivez les étapes de la référence.

Un seul magasin de clés sert à tous les pods en mode `ca` (même certificat) ; en mode `hostname`,
un certificat générique `*.<service headless>.<namespace>.svc.<domaine>` convient. Voir la section
« Sécurité » du [guide de référence](../../docs/reference/security.fr.md#sécurité). Avec ou sans ces options, n'exposez pas le
port 5701 hors du réseau des pods et limitez l'accès avec `networkPolicy.enabled` si le namespace est partagé.

## Collecter les métriques

Chaque nœud expose ses propres compteurs sur `/metrics`. Dans Prometheus, ciblez chaque
pod sur le port de l’API HTTP. Le Service répartit les requêtes entre pods et mélangerait
leurs compteurs. Si HTTPS est activé, configurez l’autorité de certification et le nom
du serveur. Si l’API est protégée, ajoutez au Secret de `security.httpClients` une ligne
`prometheus:<jeton>:metrics`, redémarrez les pods, puis donnez ce jeton à Prometheus
([exemple](../../docs/guides/metrics-grafana.fr.md#autoriser-prometheus-à-lire-les-métriques)).
Un client limité à certaines maps reçoit un refus et ne peut pas collecter les métriques du nœud.

Les MBeans de Legio ne sont enregistrés qu'avec `legio.jmx=true`. La collecte HTTP reste disponible.

## Tester le chart

```bash
charts/legio/test.sh
```

Lance `helm lint --strict`, puis `helm template` avec les valeurs par défaut, avec
[`ci/custom-values.yaml`](ci/custom-values.yaml) (toutes les branches optionnelles) et d'autres
combinaisons, et vérifie les manifestes rendus, les notes et les valeurs refusées. Aucun cluster
Kubernetes n'est contacté.

## Limites

- **Maps en mémoire par défaut** : seules les maps de `persistence.maps` survivent à l'arrêt de tous
  les pods en même temps ; les autres sont perdues.
- Le hook HTTP preStop attend SAFE au plus `preStopTimeoutSeconds` (30 s par défaut, de 1 à 300, strictement inférieur à `terminationGracePeriodSeconds`). Kubernetes poursuit ensuite l’arrêt même en cas d’échec. La sonde de disponibilité continue de refuser un rapport incomplet ou dégradé. Garder plus de pods que de copies de secours. Le nom du pod sert d’identité stable.
