[Guide de Legio](../README.fr.md) · [English](trusted-nodes.md)

<!-- À garder synchronisé avec trusted-nodes.md. -->

# Trusted Nodes

**Pour essayer sur un seul Mac**, suivez la [démo avec deux consoles et un serveur HTTPS](#deux-consoles-et-un-serveur-https-sur-un-mac). Pour un cluster sur plusieurs postes, commencez ci-dessous.

**Objectif** — faire communiquer deux membres Legio sur un réseau privé, puis retirer l’accès à l’un des deux. Chaque membre a sa clé privée et son certificat mTLS. L’administrateur contrôle la liste des certificats admis. La découverte habituelle par multicast ou par adresses initiales reste indépendante de cette autorisation.

Le mode est facultatif. Pour un cluster administré, configurez **tous** ses membres avec des profils distincts. Un client de l’API HTTP n’est pas un membre et conserve ses propres droits.

> **Disponibilité.** L’autorité doit rester joignable. Les membres la consultent au démarrage puis environ chaque seconde. Sans renouvellement pendant dix secondes, les échanges entre membres se bloquent. Une panne prolongée peut provoquer une partition et affecter les écritures. Commencez par un cluster de test sur un réseau privé.

## Préparer les postes

L’exemple utilise une autorité en `192.168.1.10`, un premier membre sur le même poste et un deuxième en `192.168.1.11`. Remplacez ces adresses par vos IPv4 fixes ou vos noms DNS. Sur une seule machine, utilisez `127.0.0.1` partout et affectez `LEGIO_PORT=5702` au second membre. Pour héberger le premier membre ailleurs, ajoutez `--node-host ADRESSE` à `init` et transférez son profil de façon confidentielle.

Installez un JDK 25 avec `keytool` sur les postes qui créent ou signent des certificats. Depuis les sources, à la racine du dépôt, sur macOS ou Linux :

```sh
./gradlew :legio-cli:installDist :legio-console:installDist :legio-server:installDist :legio-examples:installDist
export PATH="$PWD/legio-cli/build/install/legio/bin:$PWD/legio-console/build/install/legio-console/bin:$PWD/legio-server/build/install/legio-server/bin:$PWD/legio-examples/build/install/legio-demo/bin:$PATH"
umask 077
```

Reprenez les variables utiles dans chaque terminal. Sous Windows, utilisez les lanceurs `.bat`, les variables PowerShell et une ACL limitée au compte propriétaire. Autorisez les membres à joindre le port HTTPS de l’autorité (5743 par défaut) et à communiquer entre eux sur leurs ports TCP (5701 par défaut). Le protocole ne traverse pas un NAT automatiquement.

## 1. Créer le cluster et démarrer son autorité

Sur le poste administrateur, choisissez des chemins inexistants. Les répertoires parents doivent déjà exister.

```sh
export LEGIO_AUTHORITY_DIR="$HOME/.legio-trust"
legio cluster init --host 192.168.1.10 --node node-01 --out "$HOME/node-01"
legio-console --trust-admin
```

Le premier membre est approuvé lors de l’initialisation. Pour changer le port d’admission, ajoutez par exemple `--port 5744` à `init`. Ouvrez le lien privé affiché par la console sur le poste administrateur. Il donne tous les droits sur le registre. Ne le copiez pas dans un ticket ou dans des journaux partagés. Le redémarrage de la console génère un nouveau lien.

Le processus d’administration ne rejoint aucun cluster. Son écoute HTTPS sert à l’admission et à la vérification des autorisations. Pour administrer les serveurs depuis Observatory, [désignez un profil de maintenance](maintenance.fr.md#cluster-trusted-nodes) avec `LEGIO_MAINTENANCE_ADMIN`. Cette permission est distincte de la consultation du registre. La page de gestion écoute sur `127.0.0.1` à un port attribué au lancement. Le sélecteur propose **Ardoise** par défaut et **Forêt**. Le dernier contact indique un renouvellement auprès de l’autorité, enregistré au plus toutes les cinq secondes. Il ne prouve ni la présence dans la topologie ni l’état de la réplication.

**Isolez l’autorité.** Son répertoire contient la clé de signature, les secrets et le registre. Gardez-le hors des répertoires de données et de tout partage. Sur une machine commune, utilisez des comptes système distincts et rendez le dossier de l’autorité inaccessible aux membres. En exploitation, préférez un poste d’administration dédié. Les répertoires des membres contiennent aussi des secrets en clair et des clés privées. Protégez-les par les permissions du système et le chiffrement du disque.

## 2. Inviter et approuver

Dans un second terminal administrateur, utilisez le même `LEGIO_AUTHORITY_DIR` (par défaut `~/.legio-trust`).

```sh
legio cluster invite node-02 --host 192.168.1.11 --out "$HOME/node-02.invite"
```

Transférez le fichier au poste candidat par un canal confidentiel et authentifié. Il contient l’adresse et le certificat HTTPS de l’autorité ainsi qu’un jeton à usage unique. **La demande et son approbation doivent avoir lieu dans les dix minutes suivant l’invitation.**

Sur le deuxième poste, lancez la commande et laissez-la ouverte :

```sh
legio cluster join --invite-file "$HOME/node-02.invite" --out "$HOME/node-02"
```

La clé privée est générée sur ce poste. La console passe à **À vérifier**. Comparez les 64 caractères de l’empreinte SHA-256 affichée par le candidat avec celle de la demande, par téléphone ou en personne. Si elles correspondent, cliquez sur **Approuver**. En cas de doute, révoquez la demande.

En ligne de commande sur le poste administrateur, le même contrôle se fait avec :

```sh
legio cluster nodes
legio cluster approve node-02 EMPREINTE_SHA256_DU_CANDIDAT
```

Après approbation, `join` récupère une seule fois les éléments du profil. Attendez la confirmation avant de lancer le membre. Supprimez les copies de l’invitation. Si la récupération est interrompue, révoquez cette identité et utilisez un nouveau nom et un nouveau dossier. Les identifiants sont réservés définitivement. Le registre local accepte jusqu’à 1 024 identités, historique compris.

## 3. Lancer les membres

Dans le compte du premier membre, avec son propre profil :

```sh
export LEGIO_TRUST_DIR="$HOME/node-01"
legio-console --data
```

Sur le second poste :

```sh
export LEGIO_TRUST_DIR="$HOME/node-02"
export LEGIO_SEEDS=192.168.1.10:5701
legio-console --data
```

Tapez `members` dans chaque console. Les deux membres doivent apparaître. Utilisez `put test cle bonjour` sur le premier et `get test cle` sur le second. Une adresse initiale doit correspondre au nom ou à l’adresse du certificat de la cible. Sans adresses initiales, la découverte locale reste possible si le réseau autorise le multicast.

- **Rostra** — remplacez `legio-console --data` sur les deux postes par `legio-demo rostra --lan`. Utilisez un cluster de démonstration distinct. Un même profil ne doit pas servir simultanément à deux applications.
- **Java** — ajoutez le module [`io.fginc.legio:legio-trust`](../../legio-trust/README.fr.md) à l’exécution, puis utilisez `LegioNode.start()` avec la variable d’environnement ou `LegioNode.start(LegioConfig.builder().trustedNode(Path.of("/chemin/node-02")).seeds("192.168.1.10:5701").build())`.
- **Serveur** — `legio-server` exige aussi HTTPS et des identifiants HTTP. Définissez par exemple `LEGIO_HTTP_TOKEN_FILE` avec le chemin d’un fichier privé contenant un jeton aléatoire distinct. Par défaut, le serveur présente le certificat du membre. Les clients HTTP doivent alors faire confiance à `ca.der`. La révocation du membre ne désactive pas à elle seule son API locale.

Le profil fournit l’identité, l’adresse annoncée, le secret des annonces et les magasins TLS. Évitez les réglages manuels concurrents. Le transport TCP intégré impose TLS 1.3 mutuel, la vérification du nom de la cible et une liste à jour des certificats autorisés. Un profil absent ou invalide au chemin configuré fait échouer le démarrage.

## Consulter les échéances dans Observatory

Le registre refuse la consultation par défaut. Pour la déléguer, choisissez **une**
identité de console réservée à l’exploitation. Sur le poste administrateur,
indiquez cet identifiant au lancement de l’autorité. Si celle-ci est déjà en service,
planifiez son redémarrage en tenant compte du délai de dix secondes des baux.

```sh
LEGIO_TRUST_OBSERVER=observatoire legio-console --trust-admin
```

Invitez et approuvez le profil `observatoire` selon la procédure habituelle, puis
sur le poste de la console, avec ce seul profil et dans un compte séparé de l’autorité :

```sh
LEGIO_TRUST_DIR="$HOME/observatoire" legio-console --ui
```

L’autorité contrôle à chaque consultation le nom autorisé et le bail du profil approuvé.
Le droit s’attache au profil, y compris si ce profil est utilisé hors de l’interface.
Gardez le lien de session de la console privé. Aucun accès au répertoire de l’autorité
ou à la page d’administration n’est nécessaire. Le droit permet uniquement de consulter
les identifiants, les décisions et les échéances des certificats.

Dans **Membres → Nœuds autorisés**, vérifiez l’adresse de l’autorité affichée.
Le tableau présente trois informations distinctes.

| Indication | Interprétation |
|---|---|
| Décision | Approbation, invitation, attente, isolement ou révocation dans le registre. La décision d’approbation reste visible même après expiration du certificat. |
| État SWIM local | La console recherche le même identifiant dans sa vue du cluster. Un membre révoqué peut rester affiché pendant la convergence. Un nom identique ne prouve aucune identité TLS. |
| Fin de validité | Date locale du certificat émis. Alerte à 30 jours ou moins, puis indication d’expiration. Une invitation en attente n’a pas encore de certificat. |

La console interroge le registre toutes les cinq secondes. En cas de refus, de panne
ou de relevé vieux de plus de quinze secondes, elle masque les dernières décisions.
Vérifiez le profil et l’identifiant autorisé, puis la disponibilité de l’autorité.
Une console sans profil signale l’absence de configuration. Le tableau ne renouvelle
aucun certificat et ne modifie aucune décision. Pour retirer la consultation, supprimez
`LEGIO_TRUST_OBSERVER` au prochain démarrage de l’autorité. L’isolement ou la révocation
du profil retire aussi son accès dès la prochaine requête.

## 4. Retirer un accès

Dans la page, **Isoler** suspend les liaisons et **Rétablir** les autorise de nouveau. **Révoquer** est définitif. Les actions correspondantes sur le poste administrateur sont indépendantes :

```sh
legio cluster quarantine node-02
legio cluster resume node-02
legio cluster revoke node-02
```

Les autres membres coupent aussi les connexions existantes à la mise à jour des autorisations. L’affichage de la topologie peut demander un délai supplémentaire. Un certificat de membre expire après 90 jours. Pour le remplacer, invitez une nouvelle identité avant l’échéance et retirez l’ancienne après migration. La rotation n’est pas automatique, et le [rechargement des certificats](../reference/security.fr.md#renouveler-les-certificats) ne s’applique pas à ces profils.

**Limites de la révocation.** Chaque membre approuvé peut exécuter des tâches sur les autres. N’approuvez que des postes et des applications de confiance. Retirer un certificat n’efface ni les copies de données ni le secret de découverte déjà reçus, et n’arrête pas le processus ou les calculs en cours. En cas de compromission, isolez le poste, évaluez l’exposition des autres membres et renouvelez les secrets concernés. Sauvegardez l’autorité hors ligne de façon chiffrée et cohérente. Restaurer un registre ancien peut réactiver des accès retirés depuis la sauvegarde.

## Deux consoles et un serveur HTTPS sur un Mac

Les trois membres partagent les mêmes données. Chaque processus utilise son propre profil. L’autorité occupe un terminal supplémentaire et ne compte pas dans `members`.

| Terminal | Processus | Port du cluster | Accès web |
| --- | --- | --- | --- |
| 1 | Autorité | — | Lien privé affiché au lancement, admission sur le port 5743 |
| 2 | `node-01` · console | 5701 | — |
| 3 | `node-02` · console | 5702 | — |
| 4 | `node-03` · serveur | 5703 | <https://127.0.0.1:8083/> |

**Si vos deux consoles tournent déjà** sur `127.0.0.1` avec ces ports, gardez-les ouvertes et passez au [terminal 4](#terminal-4--ajouter-le-serveur). Utilisez la même autorité pour créer la troisième invitation. Si le premier profil a été créé sans `--node node-01`, il apparaît sous le nom `founder`.

### Préparer les terminaux

Utilisez un JDK 25 et des lanceurs qui proposent `legio cluster --help`. Depuis les sources, exécutez la commande Gradle de [préparation](#préparer-les-postes) une seule fois. Dans chaque terminal, depuis la racine du dépôt, ajoutez les lanceurs au chemin de recherche si nécessaire.

```sh
export PATH="$PWD/legio-cli/build/install/legio/bin:$PWD/legio-console/build/install/legio-console/bin:$PWD/legio-server/build/install/legio-server/bin:$PATH"
```

Pour un nouvel essai, choisissez un dossier privé encore inexistant. Ce scénario utilise un seul compte pour une démo locale. En exploitation, [isolez l’autorité](#1-créer-le-cluster-et-démarrer-son-autorité) des membres. Reprenez ces deux lignes dans chaque terminal. Si vous avez déjà une autorité, gardez son chemin actuel (par défaut `$HOME/.legio-trust`) et adaptez les chemins des profils.

```sh
export DEMO="$HOME/legio-demo-local"
export LEGIO_AUTHORITY_DIR="$DEMO/authority"
```

### Terminal 1 — créer et démarrer l’autorité

Si `legio cluster init` affiche `Required: --host`, précisez l’adresse de l’autorité avec `--host` et le dossier du premier profil avec `--out`. Exécutez ces commandes une seule fois.

```sh
mkdir -m 700 "$DEMO"
legio cluster init --host 127.0.0.1 --node node-01 --out "$DEMO/node-01"
```

Démarrez ensuite l’autorité. Ouvrez le lien privé affiché dans le terminal et gardez le processus actif pendant tout l’essai.

```sh
legio-console --trust-admin
```

### Terminal 2 — lancer le premier membre

Le premier membre est déjà approuvé. Les commandes de cette démo limitent le transport entre membres à la boucle locale et utilisent des adresses explicites pour la découverte.

```sh
LEGIO_TRUST_DIR="$DEMO/node-01" LEGIO_BIND_ADDRESS=127.0.0.1 \
  LEGIO_PORT=5701 LEGIO_MULTICAST=false legio-console --data
```

### Terminal 3 — inviter le deuxième membre

```sh
legio cluster invite node-02 --host 127.0.0.1 --out "$DEMO/node-02.invite"
legio cluster join --invite-file "$DEMO/node-02.invite" --out "$DEMO/node-02"
```

Pendant que `join` attend, comparez son empreinte SHA-256 avec celle de la demande dans la page **Trusted Nodes**. Si elles correspondent, cliquez sur **Approuver**. Attendez la confirmation dans le terminal, puis lancez la deuxième console.

```sh
LEGIO_TRUST_DIR="$DEMO/node-02" LEGIO_BIND_ADDRESS=127.0.0.1 \
  LEGIO_PORT=5702 LEGIO_SEEDS=127.0.0.1:5701 legio-console --data
```

### Terminal 4 — ajouter le serveur

**Si vos deux consoles tournent déjà**, gardez le même `LEGIO_AUTHORITY_DIR` que dans le terminal 1. Par exemple, pour des profils `~/node-01` et `~/node-02` et l’autorité par défaut, tapez `export DEMO="$HOME"` dans ce nouveau terminal. Le troisième profil sera créé dans `~/node-03`. Vérifiez que `legio cluster nodes` affiche les deux membres approuvés. Si vous avez suivi les étapes précédentes, gardez les variables de la démo.

```sh
legio cluster invite node-03 --host 127.0.0.1 --out "$DEMO/node-03.invite"
legio cluster join --invite-file "$DEMO/node-03.invite" --out "$DEMO/node-03"
```

Vérifiez l’empreinte de **node-03** et approuvez la demande comme pour **node-02**. Une fois le profil installé, créez un jeton opérateur **une seule fois**. Ce jeton donne accès à l’API du serveur. Le certificat du profil sert aux communications entre membres.

```sh
(umask 077; set -C; openssl rand -hex 32 > "$DEMO/node-03/http.token")
```

Démarrez le serveur en indiquant le deuxième membre comme point de contact. Le profil active HTTPS. `LEGIO_BIND_ADDRESS` limite le transport du cluster, mais le serveur écoute sur toutes les interfaces pour l’API HTTPS. Réservez cet essai à un réseau privé et filtrez le port 8083 si nécessaire.

```sh
LEGIO_TRUST_DIR="$DEMO/node-03" LEGIO_BIND_ADDRESS=127.0.0.1 \
  LEGIO_PORT=5703 LEGIO_SEEDS=127.0.0.1:5702 \
  LEGIO_HTTP_PORT=8083 LEGIO_HTTP_TOKEN_FILE="$DEMO/node-03/http.token" \
  legio-server
```

### Vérifier les trois membres et lire une valeur par HTTPS

Dans la première console Legio, attendez que `members` affiche les trois ports, puis écrivez une valeur.

```text
members
put test cle bonjour
```

Dans la deuxième console, tapez `get test cle`. Vous devez lire `bonjour`.

Dans un autre terminal du Mac, reprenez la variable `DEMO`. Le navigateur peut signaler une autorité inconnue. Pour vérifier le certificat sans désactiver le contrôle TLS, convertissez le certificat public de l’autorité au format PEM et indiquez-le à `curl`. Le jeton passe par l’entrée standard.

```sh
openssl x509 -inform DER -in "$DEMO/node-03/ca.der" -out "$DEMO/node-03/ca.pem"
printf 'Authorization: Bearer %s\n' "$(cat "$DEMO/node-03/http.token")" |
  curl -fsS --cacert "$DEMO/node-03/ca.pem" -H @- https://127.0.0.1:8083/maps/test/cle
```

Le serveur doit renvoyer **`bonjour`**. Une réponse `401` indique un problème de jeton. Si la connexion TLS échoue, vérifiez que le certificat vient de la bonne autorité et que l’adresse utilisée correspond à celle de l’invitation.

### Arrêter et relancer

Arrêtez le serveur avec `Ctrl+C`, quittez les deux consoles avec `quit`, puis arrêtez l’autorité en dernier. Pour reprendre, restaurez les variables des terminaux et relancez uniquement `legio-console --trust-admin`, les deux consoles et `legio-server`, dans cet ordre. Conservez les profils et le jeton. Les invitations sont à usage unique et expirent au bout de dix minutes. Sans persistance configurée, réécrivez la valeur de test après un arrêt complet.
