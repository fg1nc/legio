[Guide de Legio](../README.fr.md) · [English](doctor.md)

<!-- À garder synchronisé avec doctor.md. -->

# Diagnostiquer un membre avec Observatory

Dans **Accueil**, cliquez sur **Diagnostic**. Notez le nom de l’observateur : les problèmes
affichés sont ceux qu’il voit. Le rapport de `doctor` reste
un instantané daté de la vue de l’observateur.

- Avec `legio-console --ui`, cliquez sur **Lancer les contrôles**. La console exécute
  `doctor --json` sur son propre membre avec un budget de collecte de cinq secondes.
  Fermer la fenêtre ne provoque pas de nouvelle collecte.
- Sur la page d’un serveur, copiez la commande affichée et exécutez-la dans un terminal
  après avoir vérifié l’adresse HTTP. Cette page reste en lecture seule. Pour contrôler
  un autre serveur, utilisez son adresse HTTP explicite. Le port affiché dans
  **Membres** ne suffit pas pour le déterminer.

```sh
legio --server https://noeud.example.org doctor --json
```

Si le serveur est protégé, utilisez un jeton opérateur via `LEGIO_TOKEN_FILE`.
Le navigateur ne transmet aucun jeton de console aux autres membres.

| Contrôle | Périmètre | Où poursuivre |
|---|---|---|
| Réseau | Disponibilité et suspects vus par l’observateur | [Découverte et liaisons](operations.fr.md) |
| Copies | Partitions et blocs de fichiers du cluster | [Redondance](data.fr.md) |
| Stockage | Persistance et pertes vues localement | [Reprise des volumes](persistence.fr.md) |
| Mémoire hors tas | Membres du cluster avec limite atteinte à 90 % ou plus | Comparer les compteurs `storage.offHeap` dans `info --json` |
| Configuration | Quorums et placement vus par l’observateur | [Quorums](../reference/cluster.fr.md#protection-split-brain) et topologie des membres |

Un diagnostic **sain** porte uniquement sur ces contrôles au moment du relevé.
Si le résultat est **dégradé**, suivez le lien du contrôle en défaut.
Si le rapport est **incomplet**, traitez les contrôles indisponibles comme inconnus,
vérifiez les droits, la version de l’API et les réponses des membres puis relancez
la collecte. Les autres résultats restent consultables. Aucun contrôle ne lance
de réparation ou de maintenance.

Les liens de la fenêtre ouvrent le guide embarqué, disponible hors ligne.
Voir aussi [la commande et ses codes de sortie](../../legio-cli/README.fr.md#diagnostic-avec-doctor).
