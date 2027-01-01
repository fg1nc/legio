<!-- À garder synchronisé avec README.md. -->

# legio-stress

[English](README.md)

Le banc d'essai en charge des versions candidates : un vrai cluster de machines virtuelles, une charge
HTTP croissante, des pannes, puis un rapport comparé à celui de la version précédente. Ni bibliothèque
ni artefact publié.

- **Machines** : 3 VM Debian montées par Vagrant ([`vagrant/`](vagrant/Vagrantfile)), 4 `legio-server`
  par VM, lancés par systemd depuis l'image Docker de la version testée. Le secret de cluster et le
  jeton HTTP sont tirés à chaque essai. `LEGIO_HOST` désigne la VM : les copies d'une partition sont
  sur des VM différentes.
- **Client** : la machine hôte, hors du cluster. Elle envoie la charge et provoque les pannes.
- **Fournisseurs** : Hyper-V (Windows, par défaut), VirtualBox, Parallels.

## Sur un Mac ou sous Linux

Il faut Java 25, Vagrant, et VirtualBox 7.1 ou plus (Apple silicon compris), ou Parallels Desktop avec
`vagrant plugin install vagrant-parallels`. Au moins 16 Gio de mémoire.

```bash
brew install --cask vagrant virtualbox
scripts/stress/local.sh                                  # 30 minutes, toutes les pannes
scripts/stress/local.sh --duration 10m --faults none     # plus court, sans panne
```

Le script construit l'image pour le processeur de la machine, choisit la taille des VM selon la mémoire
totale, lance l'essai et détruit les VM. Le rapport est dans `build/stress/<date>/report.md`.

| Mémoire totale | Par VM | Serveurs par VM |
|---|---|---:|
| 48 Gio ou plus | 4 vCPU, 6 Gio | 4 |
| 24 Gio ou plus | 2 vCPU, 4 Gio | 3 |
| 16 Gio ou plus | 2 vCPU, 3 Gio | 2 |

| Variable | Effet |
|---|---|
| `VAGRANT_DEFAULT_PROVIDER` | `virtualbox` ou `parallels`, sinon le premier trouvé |
| `LEGIO_STRESS_MEMORY_MB`, `LEGIO_STRESS_CPUS`, `LEGIO_STRESS_SERVERS` | Taille des VM et nombre de serveurs |
| `LEGIO_STRESS_KEEP=1` | Garde les VM après l'essai |

Ne comparez que des essais de la même machine et de la même taille : un portable ne donne pas les
débits d’une machine réservée aux essais.

## Avec Docker, plus léger

La même charge, les mêmes pannes réseau et le même rapport, dans des conteneurs. Il faut Java 25 et
Docker, avec environ 5 Gio de mémoire au lieu de 9 à 18 pour les VM.

```bash
scripts/stress/docker.sh                                      # 10 minutes, trois pannes
scripts/stress/docker.sh --faults partition --duration 5m     # la coupure réseau seule
```

Par défaut : trois « machines » de deux serveurs, 768 Mio par conteneur (`--container-memory-mb`).
Différences avec les VM :

- réseau : de vraies connexions TCP, une interface et une adresse par conteneur, mais un seul noyau pour
  tous, sans carte réseau virtuelle. Ni ce mode ni les VM d'un même PC ne testent un réseau physique ;
- `partition` : mêmes règles iptables, dans chaque conteneur ;
- `vm-crash` : les conteneurs d'une machine sont tués ensemble, mais le noyau et son cache disque
  survivent : ce n'est pas une coupure de courant ;
- `clock-skew` : sur demande (`--faults clock-skew`), avec `libfaketime`, qui ralentit la lecture de l'heure :
  ne comparez pas les débits de cet essai aux autres ;
- `disk-full` : ignorée, les conteneurs partagent le disque de l'hôte.

Seul l'essai sur VM autorise une publication. [`stress-docker.yml`](../.github/workflows/stress-docker.yml)
lance un essai court sur les PR qui modifient le banc.

## Sans machine virtuelle ni Docker

Pour mettre au point le banc : des processus locaux, avec `vm-crash` et `rolling-restart` seulement. Sous
Windows, un redémarrage est un arrêt brutal, et le CPU et la mémoire ne sont pas mesurés.

```bash
./gradlew :legio-server:installDist :legio-stress:installDist
legio-stress/build/install/legio-stress/bin/legio-stress run --version dev --provider local \
  --distribution legio-server/build/install/legio-server --servers 1 --duration 150s \
  --steps 2,4 --step-length 15s --fault-length 10s --faults vm-crash,rolling-restart
```

## Déroulé

1. Paliers de clients simultanés, sans panne : le débit le plus haut donne la saturation.
2. Plateau à ce niveau. Les pannes se suivent : ordre, instants et victimes viennent de la graine.
3. Arrêt de la charge, retour de tous les membres et de l'état `SAFE`, puis relecture de chaque écriture
   confirmée avec le vérificateur de [`legio-chaos`](../legio-chaos/README.fr.md). Au plus 32
   relectures à la fois.

| Panne | Effet |
|---|---|
| `vm-crash` | Une VM est coupée sans arrêt propre, puis redémarrée |
| `partition` | Plus aucun trafic entre deux VM (iptables) |
| `rolling-restart` | Chaque serveur redémarre à son tour, une fois le cluster `SAFE` |
| `disk-full` | Le banc vérifie les copies avant de remplir le disque de données d’une VM. Après libération, il répare les serveurs de cette VM un par un et vérifie le retour à `SAFE`. |
| `clock-skew` | L'horloge d'une VM avance (90 s par défaut), NTP coupé |

**Reprise après saturation du disque.** Un journal qui a échoué refuse les écritures jusqu’au redémarrage du serveur. Le cluster peut donc rester en `AT_RISK` jusqu’à la réparation du dernier journal. Pour ce scénario, le banc exige au moins une copie de secours et un cluster `SAFE` avant de remplir le disque.

Entre les redémarrages, le banc vérifie les métriques locales de chaque serveur. Tous doivent être prêts, voir tous les membres, avoir un placement sur des hôtes distincts et servir les maps persistantes sans perte déclarée. Seuls les serveurs de la VM touchée qui attendent encore leur redémarrage peuvent signaler des copies manquantes. Si un serveur déjà redémarré ne récupère pas ses copies, le banc s’arrête avant le suivant. Le scénario `rolling-restart` continue d’exiger `SAFE` avant chaque arrêt.

## Options de `run`

| Option | Défaut | Effet |
|---|---|---|
| `--version` | obligatoire | Version inscrite dans le rapport |
| `--duration` | `30m` | Charge totale, paliers compris |
| `--steps`, `--step-length` | `8,16,32,64,128`, `60s` | Clients de chaque palier et durée d'un palier |
| `--faults` | les cinq | Liste, ou `none` |
| `--fault-length`, `--clock-skew` | `60s`, `90` | Durée d'une panne, décalage en secondes |
| `--shuffle`, `--seed` | `true`, tirée | Ordre tiré de la graine |
| `--servers`, `--backups` | `4`, `2` | Serveurs par VM, copies de secours |
| `--consistency` | `QUORUM` | Niveau des écritures vérifiées |
| `--witness-writers`, `--witness-pause-ms` | un par serveur, `50` | Écrivains vérifiés |
| `--keys`, `--value-bytes`, `--file-bytes` | `10000`, `1024`, `65536` | Taille des données |
| `--mix` | voir `Workload.Op` | Poids des opérations, par exemple `map.put=50,file.rw=0` |
| `--recovery-timeout`, `--sample-every` | `5m`, `30s` | Attente de `SAFE`, relevé du CPU et de la mémoire |
| `--baseline` | aucun | `stress.properties` de référence |
| `--max-drop`, `--max-rise`, `--floor-us` | `15`, `30`, `2000` | Baisse de débit et hausse de p99 admises (%), hausse ignorée (µs) |
| `--out` | `build/stress` | Dossier du rapport |

Codes de sortie : `0` réussi, `1` écriture perdue, panne en échec ou erreur, `2` régression de
performance seulement, `64` arguments invalides.

## Sous Windows

Préparez la machine une fois :

1. Hyper-V actif, avec le « Default Switch », Java 25 et Vagrant : `winget install Hashicorp.Vagrant`.
2. Un compte administrateur : le banc crée des VM et coupe leur alimentation.
3. Variables facultatives : `VAGRANT_HOME` et `VAGRANT_DOTFILE_PATH`, pour placer les images et l'état
   des VM sur un autre disque.

Puis, dans PowerShell, à la racine du dépôt :

```powershell
$env:VAGRANT_CWD = "$PWD\legio-stress\vagrant"
$env:VAGRANT_DEFAULT_PROVIDER = "hyperv"
$banc = ".\legio-stress\build\install\legio-stress\bin\legio-stress.bat"

.\gradlew.bat :legio-server:jibBuildTar :legio-stress:installDist
& $banc plan --shrink true --env plan.env
Get-Content plan.env | ForEach-Object { $nom, $valeur = $_ -split '=', 2; Set-Item "env:$nom" $valeur }

vagrant up
& $banc run --version X.Y.Z-RCn --servers $env:LEGIO_STRESS_SERVERS
vagrant destroy --force
```

`plan` compare la taille voulue à la mémoire libre, moins une réserve de 4 Gio. Avec `--shrink true`, il
réduit les VM et leur nombre de serveurs si la mémoire manque ; sans cette option, il refuse. Dans les
deux cas, il refuse en dessous de 3 Gio par VM : il faut au moins 13 Gio libres, et 22 Gio pour la taille
prévue.
