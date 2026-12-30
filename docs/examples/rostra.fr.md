[Guide de Legio](../README.fr.md) / Exemples · [English](rostra.md)

<!-- À garder synchronisé avec rostra.md. -->

# Rostra : discuter en temps réel sur trois nœuds

Rostra est une démo de discussion en temps réel : un forum, des messages privés, des sondages et
des fichiers, hébergés par trois membres Legio. Vous arrêtez un membre et la discussion continue.

Rostra se lance depuis une copie du dépôt (`git clone https://github.com/fg1nc/legio.git`). Utilisez
la même révision de Legio et un JDK 25 sur chaque poste. Les commandes Gradle se lancent à la racine du dépôt.

| Démonstration | Commande depuis les sources | Après `./gradlew devInstall` |
| --- | --- | --- |
| Trois membres sur un seul poste | `./gradlew demo -Pdemo=rostra` | `legio-demo rostra` |
| Un membre par poste sur le réseau local | `./gradlew demo -Pdemo=rostra --lan` | `legio-demo rostra --lan` |
| Afficher le lien sans ouvrir le navigateur | `./gradlew demo -Pdemo=rostra --no-browser` | `legio-demo rostra --no-browser` |

Le navigateur par défaut s’ouvre dès que le serveur répond. Le terminal affiche toujours
l’adresse **Rostra** en `http://127.0.0.1:…/`. Chaque participant ouvre celle de **son propre poste**.
Les options se combinent, par exemple `legio-demo rostra --lan --no-browser`. Sous Windows,
remplacez `./gradlew` par `.\gradlew.bat`. Arrêtez la démo avec `Ctrl+C` dans le terminal.

## Sur un seul poste

1. Lancez la première commande du tableau ou, dans la [galerie](demos.fr.md#galerie-web-locale),
   cliquez sur **Rostra**, **Lancer la démo** puis **Ouvrir Rostra**. La galerie laisse le choix
   du moment d’ouverture et arrête la session après 30 minutes.
2. La flèche à côté de **Messages privés** ouvre un autre profil dans un nouvel onglet.
   Les trois profils **Démo** répondent automatiquement en privé. Pour partir d’un forum vide,
   définissez `LEGIO_ROSTRA_EMPTY=true` dans l’environnement avant le lancement.
3. Cliquez sur **A**, **B** ou **C** pour changer le membre utilisé par l’onglet. Dans
   **Gérer les nœuds**, arrêtez le membre actif, relisez la conversation puis redémarrez-le.

Les trois membres TCP tournent dans la même JVM, avec une copie de secours. Ce mode reste
isolé du réseau. Le mode `-Pdemo=all` vérifie la reprise automatiquement puis se termine.

## Sur trois postes du réseau local

Utilisez un réseau de confiance. La démo garde son interface HTTP sur la boucle locale.
Seuls les membres Legio communiquent entre les machines. Le secret authentifie les membres.
Sans TLS, le trafic entre eux circule en clair. Les réglages `LEGIO_TLS_*` sont disponibles
pour [configurer TLS](../reference/security.fr.md#sécurité). Réservez cette démo à des données fictives.

**Avec [Trusted Nodes](../guides/trusted-nodes.fr.md)**, donnez à chaque poste un profil
approuvé différent. Sur chaque machine, définissez `LEGIO_TRUST_DIR` avec le chemin du profil
local et lancez `legio-demo rostra --lan`. Laissez l’autorité en fonctionnement. Les liaisons
entre les postes utilisent le mTLS. Les deux étapes suivantes concernent le mode manuel.

**1. Générer un seul secret pour les trois postes.** Utilisez l’une des commandes suivantes
sur le premier poste et partagez la valeur par un canal privé. Utilisez un secret dédié à
cette session, distinct de celui d’un autre cluster.

Sur macOS ou Linux avec OpenSSL

```bash
openssl rand -base64 32
```

Sous Windows PowerShell

```powershell
$bytes = New-Object byte[] 32
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($bytes)
$rng.Dispose()
[Convert]::ToBase64String($bytes)
```

**2. Lancer Rostra sur les trois postes.** Dans chaque terminal, collez la même valeur à
l’invite. Commencez par le premier poste puis lancez les deux autres.

Sur macOS ou Linux avec Bash ou Zsh

```bash
printf 'Secret partagé : '
read -rs LEGIO_CLUSTER_SECRET
printf '\n'
export LEGIO_CLUSTER_SECRET
./gradlew demo -Pdemo=rostra --lan
```

Sous Windows PowerShell

```powershell
$secret = Read-Host "Secret partagé" -AsSecureString
$env:LEGIO_CLUSTER_SECRET = [System.Net.NetworkCredential]::new('', $secret).Password
.\gradlew.bat demo -Pdemo=rostra --lan
```

**3. Vérifier la démo.** Dans **Cluster Legio**, attendez **3 nœuds en ligne** et vérifiez
les adresses dans **Détails du réseau**. **Ici** désigne le membre local. Le forum
démarre vide. Chaque personne peut changer de nom et de portrait en bas à gauche.

- Le premier poste écrit dans **Général**. Le deuxième crée un sondage et le troisième vote.
- Le premier envoie un fichier en privé au deuxième. Vérifiez que le troisième ne voit pas
  cette conversation dans son interface.
- Quand la réplication est à jour, fermez le troisième membre avec `Ctrl+C`. Vérifiez que
  les deux autres continuent à discuter. Relancez le troisième et retrouvez le fil public.
  En mode LAN, chaque poste contrôle uniquement son propre membre.

**Si un poste reste seul**, vérifiez le secret et les autorisations réseau de Java,
notamment **Réseau local** sur macOS. Le multicast utilise **UDP 54327** par défaut.
Autorisez entre les postes le port **TCP** indiqué sur la ligne **Nœud Legio** (5701 par
défaut, puis le prochain port libre). Le port HTTP de Rostra reste privé. Un Wi-Fi invité
peut interdire toute communication directe entre ses clients.

Si seul le multicast est bloqué, laissez le premier membre en marche et relancez les autres
avec son adresse **Nœud Legio**. Remplacez l’adresse d’exemple et gardez le même secret.

```bash
export LEGIO_SEEDS=192.168.1.10:5701
./gradlew demo -Pdemo=rostra --lan
```

```powershell
$env:LEGIO_SEEDS = '192.168.1.10:5701'
.\gradlew.bat demo -Pdemo=rostra --lan
```

Si le poste annonce une adresse VPN, définissez `LEGIO_PUBLIC_ADDRESS` avec sa propre
adresse LAN. Pour revenir au multicast par défaut, retirez `LEGIO_SEEDS` et tout réglage
`LEGIO_MULTICAST` explicite. Après la démo, fermez le terminal ou effacez les variables
d’environnement de la session.

**Limites.** Chaque conversation conserve au plus 100 messages en mémoire. Chaque processus
accepte jusqu’à 32 Mio de fichiers cumulés, avec 2 Mio maximum par pièce jointe. Les profils
sont temporaires et sans mot de passe. Arrêter le dernier membre efface les données.
