# Passer d’une version publiée à celle du dépôt

Ce parcours lance de vrais processus dans deux versions de Legio, sur les mêmes disques, et compare ce qu’ils
rendent avec ce que promet la [page de mise à jour](../../../docs/guides/upgrade.fr.md). Il reste hors de `./gradlew build` :
il télécharge la version publiée et dure une vingtaine de minutes. Il demande un JDK 25 dans `JAVA_HOME`, Python 3.10
ou plus récent et le réseau la première fois. Depuis la racine du dépôt :

```sh
python3 scripts/qualification/upgrade/upgrade.py                 # tout
python3 scripts/qualification/upgrade/upgrade.py disk clients    # une partie
python3 scripts/qualification/upgrade/upgrade.py --to 0.10.0     # les JAR publiés à la place du dépôt
```

| Cas | Déroulement |
|---|---|
| `disk` | Trois membres de l’ancienne version sont tués (`SIGKILL`) avec une session CP ouverte et un lot durable en cours. La nouvelle version reprend leurs disques. Une copie des mêmes disques relancée dans l’ancienne version sert de témoin |
| `back` | Retour à l’ancienne version sur les mêmes disques, sans puis avec chaque sorte de nouvel objet |
| `mixed` | Les membres changent de version un par un. La documentation le déconseille : le rapport dit ce qui échoue, et le script vérifie qu’aucune écriture confirmée d’une seule clé ne se perd |
| `clients` | Clients Java et Python des deux versions, sur des `legio-server` des deux versions. Un nouveau client sur d’anciens serveurs doit recevoir `UnsupportedCapabilityException` sans rien changer |

Chaque lancement écrit `report.md`, les disques et les logs dans `build/qualification/upgrade/<date>`. Dans la dernière colonne,
`ok` et `BROKEN` comparent une promesse à ce qui s’est passé, `-` note un comportement que rien ne promet. Le script se
termine en erreur s’il trouve un `BROKEN`. `--work` change de répertoire et `--from` part d’une autre version publiée.

## Adapter

- [Member.java](Member.java), [Client.java](Client.java) et [Kept.java](Kept.java) n’utilisent que l’API de l’ancienne version. Ils sont
  compilés une seule fois, avec elle : la nouvelle version doit encore exécuter les mêmes classes.
- [Newer.java](Newer.java), [NewerClient.java](NewerClient.java) et la liste `newer` de [client.py](client.py) appellent ce que la
  nouvelle version ajoute. Le rapport nomme les capacités qu’ils n’essaient pas encore.
