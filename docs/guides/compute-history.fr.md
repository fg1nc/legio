[Guide de Legio](../README.fr.md) / Exploitation · [English](compute-history.md)

<!-- À garder synchronisé avec compute-history.md. -->

# Retrouver un calcul et son résultat

1. Dans **Calculs**, onglet **Exécutions**, ouvrez un identifiant ou collez le `Handle.id()` de l’action puis cliquez sur **Ouvrir**. Conservez l’identifiant ou le fragment `#datasets/<id>` pour retrouver ce calcul depuis une nouvelle session. Ne partagez jamais un lien de lancement contenant un jeton.
2. Consultez les tentatives conservées. Après une perte de cache, l’étape peut échouer et le moteur repartir avec un nouvel identifiant. Les nouvelles tentatives restent rattachées à l’identifiant initial. Les anciennes versions ne conservent pas ce lien. Une relance de tâche au sein d’une étape est comptabilisée séparément.
3. Vérifiez les événements observés par le service web pendant le calcul. **Actualiser** recharge les événements. Une coïncidence horaire ne suffit pas à en déduire une cause. Cet historique local est borné et peut être vide après un redémarrage du service ou si les horloges divergent.
4. Cliquez sur **Consulter le résultat** pour vérifier l’état final de l’action. Une réduction locale ou la validation d’une écriture peut encore échouer après la réussite des étapes. Répétez la consultation pour obtenir l’état à jour.

## Accès et rétention

Les étapes restent consultables environ dix minutes après la fin du job. Les actions [publiées explicitement](compute.fr.md) ont une durée de rétention indépendante, de 1 ms à 1 h après leur fin. La recherche fonctionne même lorsque l’historique des étapes est vide.

| Affichage | Interprétation |
| --- | --- |
| Résultat expiré | La date limite de lecture est dépassée. Les données ne sont plus renvoyées. |
| Résultat non conservé ou identifiant inconnu | L’action n’était pas publiée, son enregistrement a déjà été supprimé ou l’identifiant ne correspond à aucune publication. |
| Ce membre ne peut pas lire le résultat | Seul le membre émetteur ou un lecteur ou contrôleur explicitement autorisé peut lire la publication. La console légère possède son propre UUID. |
| Action réussie sans valeur | L’action peut renvoyer une sortie nommée ou ne produire aucune valeur. |

Sur le serveur, la consultation exige les droits opérateur et les droits du membre sur la publication. `GET /api/datasets/jobs` ne charge aucun résultat. `GET /api/datasets/result?id=<id-initial>` fournit un aperçu textuel de 4 096 caractères au maximum, suivi de `…` en cas de troncature. Certains types ne permettent qu’une description. Utilisez `Datasets.on(legio).outcome(id)` avec les classes applicatives pour lire la valeur complète.

## Suivre les tâches et mesurer leurs ressources

Ouvrez **Calculs**, onglet **Tâches**, sur le serveur ou sur la console.
Cliquez sur le nom d’un calcul pour isoler ses exécutions. Une diffusion à deux membres montre par exemple
deux tâches rattachées au même calcul. Le filtre reste actif pendant les mises à jour. Pour un Dataset,
**Voir les étapes** retrouve aussi son graphe et les tentatives de l’action.

- **Exécuteur** indique qui a réalisé le travail. **De** désigne le membre qui l’a envoyé. Une console lite peut soumettre une tâche.
- **Tentative** donne le numéro du placement pour un appel, le tour d’une agrégation, l’identifiant de tentative d’une étape Dataset ou le numéro de réservation d’un job nommé. Les refus avant démarrage ne produisent aucune ligne.
- **Durée** couvre l’exécution locale, hors attente dans la file et livraison. La réussite locale peut précéder un échec du calcul global, par exemple lors de la réduction. L’heure de départ dépend de l’horloge du membre.
- **Résultat** indique la taille sérialisée en octets. Un échec indique la classe de l’exception. Le rapport ne charge ni valeur, ni message d’erreur applicatif. Les noms des jobs enregistrés restent visibles. Évitez les secrets dans ces noms.

### Activer le profilage sur les membres de données

Par défaut, Legio utilise des threads virtuels. La JVM ne fournit pas leurs compteurs individuels de CPU et d’allocation.
Pour une session de mesure, ajoutez l’option JVM `-Dlegio.compute.profile=true` au démarrage de chaque exécuteur concerné.
Exemple sur macOS ou Linux si aucune autre option de lancement n’est requise pour le serveur local :

```bash
JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Dlegio.compute.profile=true" legio-server
```

Les tâches soumises à la limite de concurrence utilisent alors chacune un thread de plateforme dédié.
La limite `taskConcurrency` reste en vigueur. Ce mode ajoute le coût de création et de pile native des threads.
Les services de longue durée restent sur des threads virtuels. Redémarrez sans cette option pour revenir au fonctionnement par défaut.

Le **CPU** correspond au temps processeur du thread de la tâche. **Tas alloué** cumule les octets alloués par ce thread,
y compris les objets déjà libérés. La mémoire résidente, les allocations hors tas et le travail d’autres threads ou processus
sont exclus. Les compteurs dépendent de la JVM. Le tiret indique une mesure indisponible, distincte d’un zéro mesuré.
Les totaux portent sur les tâches filtrées de l’échantillon courant et indiquent la fraction mesurée si elle est partielle.

### Périmètre du relevé

`GET /api/observatory/compute?offset=0` interroge jusqu’à 16 membres de données à partir de la position demandée.
Utilisez **Membres suivants** pour avancer. Les membres sans réponse sont signalés. Chaque membre répond avec au plus
64 exécutions, en priorité celles en cours, puis les plus récemment terminées depuis dix minutes au maximum.
Le journal local disparaît au redémarrage. Un membre sorti du cluster ne fournit plus de relevé.
L’API est réservée à l’opérateur côté serveur avec interface web activée et à la session authentifiée côté console.
Un relevé des tâches n’accorde aucun droit supplémentaire sur les résultats publiés.
