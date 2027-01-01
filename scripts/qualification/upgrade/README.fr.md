<!-- À garder synchronisé avec README.md. -->

# Passer d’une version publiée à celle du dépôt

[English](README.md)

Ce parcours lance de vrais processus dans deux versions de Legio, sur les mêmes disques, et compare ce qu’ils
rendent avec ce que promet la [page de mise à jour](../../../docs/guides/upgrade.fr.md). Il reste hors de `./gradlew build` :
il télécharge la version publiée et dure une dizaine de minutes. Il demande un JDK 25 dans `JAVA_HOME`, Python 3.10
ou plus récent et le réseau la première fois. Depuis la racine du dépôt :

```sh
python3 scripts/qualification/upgrade/upgrade.py                 # tout
python3 scripts/qualification/upgrade/upgrade.py disk clients    # une partie
python3 scripts/qualification/upgrade/upgrade.py --from 0.9.0 --to 0.10.0  # parcours historique
```

Par défaut, le point de départ est la **0.10.0 publiée**. La cible est le code du dépôt.
Les deux versions doivent rester sur des protocoles distincts. Un membre 0.10.0 qui rencontre
la 0.11.0 au démarrage doit s’arrêter sur un refus explicite. Le test simulant deux groupes
déjà démarrés se trouve dans `OtherVersionSimulationTest`.

| Cas | Déroulement |
|---|---|
| `disk` | Trois membres de l’ancienne version sont tués (`SIGKILL`) avec une session CP ouverte et un lot durable en cours. La nouvelle version reprend leurs disques. Une copie des mêmes disques relancée dans l’ancienne version sert de témoin |
| `back` | Retour à l’ancienne version sur les mêmes disques, sans puis avec chaque sorte de nouvel objet |
| `mixed` | Les deux versions se rencontrent : un membre rejoint des membres de l’autre version, dans chaque sens, puis deux anciens membres tentent de rejoindre un nouveau membre isolé. Ils doivent se refuser sans rien échanger, et ceux qui restent ensemble ne rien perdre. Le même remplacement est refait avec `legio-server` |
| `clients` | Clients Java et Python des deux versions, sur des `legio-server` des deux versions. Un nouveau client sur d’anciens serveurs doit recevoir `UnsupportedCapabilityException` sans rien changer |

Chaque lancement écrit `report.md`, les disques et les logs dans `build/qualification/upgrade/<date>`. Dans la dernière colonne,
`ok` et `BROKEN` comparent une promesse à ce qui s’est passé, `-` note un comportement que rien ne promet. Le script se
termine en erreur s’il trouve un `BROKEN`. `--work` change de répertoire et `--from` part d’une autre version publiée.

## Intégration continue

Chaque week-end et à la demande en mode `full`, [Nightly](../../../.github/workflows/nightly.yml)
exécute les quatre cas dans le job `upgrade`. Le rapport est dans l’artefact `upgrade`, y compris si un cas échoue.
Les modes `night` et `simulations` ne lancent pas ce parcours.

Pour réutiliser une campagne de `main`, [Release](../../../.github/workflows/release.yml) vérifie que les sources
sont identiques à la version près et que le build, le parcours de mise à jour et les seize groupes de simulations
ont réussi dans la même campagne. À défaut, le tag relance aussi les quatre cas avant publication.

## Adapter

- [Member.java](Member.java), [Client.java](Client.java) et [Kept.java](Kept.java) n’utilisent que l’API de l’ancienne version. Ils sont
  compilés une seule fois, avec elle : la nouvelle version doit encore exécuter les mêmes classes.
- [Newer.java](Newer.java), [NewerClient.java](NewerClient.java), le test de soumission et retrait `TaskProbe.java` et la liste `newer` de [client.py](client.py) appellent ce que la
  nouvelle version ajoute. Le rapport nomme les capacités qu’ils n’essaient pas encore.
