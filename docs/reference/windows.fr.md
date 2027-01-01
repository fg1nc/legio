[Guides Legio](../README.fr.md) / [Référence](../../REFERENCE.fr.md) · [English](windows.md)

<!-- À garder synchronisé avec windows.md. -->

# Legio sous Windows

**Jusqu’à la version 1.0, Windows est pris en charge pour le développement, pas pour la production.** Servez-vous-en
pour écrire, tester et essayer une application. Faites tourner un cluster de production sous Linux.

## Ce qui fonctionne

- **Un cluster sur une ou plusieurs machines**, avec l’API HTTP et la console. Les paquets x64 incluent Java.
  [Le premier cluster sans Docker](../guides/getting-started.fr.md#sans-docker) montre comment en démarrer un.
- **Le build et les commandes de développement**, décrits dans
  [Contribuer](../../CONTRIBUTING.fr.md#sous-windows).

Une partie des tests tourne sous Windows Server 2025 : réseau, stockage, chemins, certificats TLS, extensions du
serveur et commandes de développement. Deux serveurs et une console issus des paquets y forment aussi un cluster. La
suite complète tourne sous Linux.

## Ce qui n’est pas garanti

| Sujet | Sous Windows | Que faire |
| --- | --- | --- |
| Fichiers privés | Les données stockées, les sauvegardes, l’identité d’un nœud et les fichiers de confiance prennent les règles d’accès de leur dossier parent. Sous Linux, seul le compte du serveur peut les lire. | Placez-les dans un dossier que seul ce compte peut ouvrir. |
| Coupure de courant | Java peut forcer l’écriture du contenu d’un fichier sur le disque, mais pas celle de son nom dans le dossier. Un fichier tout juste créé ou renommé peut manquer après une coupure, et une écriture confirmée avec lui, même avec `LEGIO_PERSISTENCE_SYNC=always` ou `LEGIO_FILES_SYNC=true`. | Gardez une copie sur une autre machine. |
| Nouveaux certificats | Renommer le nouveau fichier par-dessus l’ancien fonctionne, et le membre le recharge. Windows peut refuser ce renommage tant qu’un autre programme garde le fichier ouvert. Un lien vers un dossier, comme Kubernetes en utilise pour un Secret, ne peut pas être remplacé en une seule étape. | Utilisez des fichiers ordinaires et réessayez après un refus. Le membre garde son certificat en attendant. |
| Arrêt | Seuls Ctrl-C dans la fenêtre du serveur, ou un [arrêt par la maintenance](../guides/maintenance.fr.md), lui laissent transmettre ses données et fermer ses extensions. Fermer la fenêtre laisse quelques secondes au plus. Le Gestionnaire des tâches, `taskkill /F` et `Process.destroy()` en Java n’en laissent aucune. | Arrêtez avec Ctrl-C. Après tout autre arrêt, attendez-vous aux mêmes effets qu’une panne. |
| Service | Legio ne s’installe pas comme service Windows. | Lancez-le dans une fenêtre. |

## Lancer les tests

`.\gradlew.bat build` ignore les tests qui ne s’appliquent pas à Windows et donne la raison dans le rapport. Quelques tests
créent des liens symboliques : activez le mode développeur de Windows, ou lancez-les en administrateur.
