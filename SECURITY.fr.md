# Politique de sécurité

[English](SECURITY.md)

<!-- À garder synchronisé avec SECURITY.md. -->

## Signaler une vulnérabilité

N’ouvrez pas d’issue publique pour un problème de sécurité.

Utilisez **[Report a vulnerability](https://github.com/fg1nc/legio/security/advisories/new)** sur GitHub
(onglet Security du dépôt, puis Advisories). Le signalement reste privé entre vous et les
mainteneurs jusqu’à la publication d’un correctif.

Un signalement utile indique :

- la version de Legio et la façon dont le membre tourne (embarqué dans une application, `legio-server`, image Docker, chart Helm) ;
- les réglages qui comptent (secret du cluster, TLS, jetons HTTP, Trusted Nodes) ;
- les étapes pour reproduire, et ce qu’un attaquant y gagne.

## Versions prises en charge

Legio est en bêta publique. Les correctifs de sécurité entrent dans la prochaine version de la
dernière ligne publiée, listée dans le [journal des versions](CHANGELOG.md). Les versions plus
anciennes ne reçoivent pas de correctif.

## Ce que Legio protège, et ce qu’il ne protège pas

- **Les membres d’un cluster se font confiance.** Un membre peut exécuter du code chez ses pairs. Celui
  qui détient le secret du cluster, ou un profil Trusted Nodes approuvé, a accès à toutes les données.
  Un signalement qui part d’un membre légitime n’est donc pas une vulnérabilité.
- **Le port du cluster écoute sur `127.0.0.1` par défaut.** Au-delà d’une machine, configurez le même
  `LEGIO_CLUSTER_SECRET` sur chaque membre et activez TLS. Sans TLS, le trafic entre membres n’est pas chiffré.
- **L’API HTTP de `legio-server` a sa propre adresse.** Sans contrôle d’accès HTTP, elle écoute sur `127.0.0.1`.
  Avec un jeton, ou une extension qui connecte des utilisateurs, elle écoute sur toutes les interfaces.
  `LEGIO_HTTP_BIND_ADDRESS` choisit une autre adresse. L’image Docker et le chart Helm la règlent sur `0.0.0.0` :
  donnez-leur un jeton, ou contrôlez qui atteint le port.
- **`docker/quickstart.yaml` sert à un essai local.** Son secret de cluster par défaut est public et son
  API HTTP ne demande aucun jeton. N’exposez pas ses ports à une autre machine en l’état.
- **Les clients HTTP** sont limités par des jetons et des droits par map quand le serveur est configuré avec.

La [référence de sécurité](docs/reference/security.fr.md) donne les réglages du secret du cluster, de TLS,
des jetons HTTP et du chiffrement des valeurs. Le [guide Trusted Nodes](docs/guides/trusted-nodes.fr.md)
montre comment approuver et révoquer des membres.
