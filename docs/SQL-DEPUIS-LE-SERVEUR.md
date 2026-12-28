# Interroger un cluster avec SQL Studio

SQL Studio fonctionne dans `legio-console --ui`. Le serveur exécute des plans préparés par un membre du cluster. Il ne reçoit pas de texte SQL.

## Que faire aujourd’hui

- **Depuis un poste qui atteint les membres.** `legio-console --ui`, puis **Calculs → SQL Studio**. Le
  [guide](../legio-console/README.md#sql-studio) décrit les tables et les limites.
- **Depuis un poste qui ne les atteint pas.** Lancez la console sur une machine du réseau des membres, avec
  `--ui --ui-port 8090 --no-browser`. Ouvrez un tunnel (`ssh -L 8090:127.0.0.1:8090 machine`), puis l’adresse affichée.
- **Depuis une application.** `LegioSql.on(DatasetClient.connect(node))` [prépare la requête](guides/modules.md#exemple--du-sql-dans-une-application)
  chez elle et la fait exécuter par les serveurs.

**Limite.** Dans ces trois cas, celui qui prépare la requête est un membre du cluster : il lui faut le secret du cluster, et il a
accès à toutes les données. Il n’existe pas d’accès SQL restreint à quelques tables. Il n’y a pas non plus d’image Docker de la
console pour Kubernetes.
