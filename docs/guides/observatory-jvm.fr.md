[Guide de Legio](../README.fr.md) / Exploitation · [English](observatory-jvm.md)

<!-- À garder synchronisé avec observatory-jvm.md. -->

# Lire les ressources d’une JVM distante

Dans **Membres**, sélectionnez une ligne. L’onglet **Ressources** du volet
indique l’adresse du membre, l’heure du relevé selon son horloge
et le temps écoulé depuis sa réception par le navigateur. Les informations
apparaissent au prochain rafraîchissement, normalement dans les deux secondes.
Le graphique de l’accueil continue de représenter le nœud qui sert la page.

| Mesure | Comment la lire |
| --- | --- |
| CPU | Temps CPU du processus entre deux relevés, rapporté au nombre de processeurs accessibles à la JVM. Le premier relevé et le premier après plus de dix secondes sans mesure affichent un tiret. |
| Tas JVM | Octets utilisés et taille maximale du tas. |
| Tampons directs | Octets de mémoire native des tampons directs NIO. Cette valeur ne couvre pas toute la mémoire native du processus. |
| Maps hors tas | Mémoire utilisée et réservée par Legio pour les maps hors tas. Cette ligne provient du rapport de stockage, uniquement quand il en signale. |
| Threads plateforme | Nombre courant de threads de plateforme. Les threads virtuels sont exclus. |
| Cycles et temps GC | Compteurs cumulés de tous les collecteurs depuis le démarrage, en cycles et en millisecondes. Le temps cumulé ne mesure pas directement les pauses de l’application. |
| Durée de marche et Java | Temps depuis le démarrage du processus et version du runtime Java. |

Deux membres embarqués dans le même processus partagent la JVM. Les compteurs
de processus reflètent aussi le travail des autres applications de cette JVM.
Un tiret indique une valeur indisponible. Zéro signifie qu’elle a été mesurée.
Après perte de la liaison, changement de génération ou échec de la mesure,
attendez un nouveau relevé du membre avant de conclure.

Pour suivre ces ressources dans le temps, utilisez les [séries `legio_jvm_…`](../reference/observability.fr.md#ressources-de-la-jvm)
de `GET /metrics`. Elles comprennent le temps CPU cumulé et ne changent pas les mesures de cette page.

## Collecte et droits

Le navigateur contacte uniquement le service qui lui a fourni la page. La route
`GET /api/observatory/jvm?member=<uuid>&generation=<génération>` exige les droits
opérateur du serveur ou la session de la console locale. Elle disparaît du
serveur avec `LEGIO_UI=false`. La console demande les mesures au membre vivant
par le transport du cluster, comme pour les statistiques de stockage. Elle
n’utilise aucune adresse HTTP annoncée par les pairs. Aucun jeton HTTP ne
circule entre membres pour ce diagnostic.

L’API Java `LegioNode.jvmInfo(uuid, generation)` est disponible pour les membres
du cluster, y compris les applications embarquées sans serveur HTTP. Les membres
du cluster doivent donc être de confiance. Sur le membre interrogé, installez
[`legio-metrics`](../../legio-metrics/README.fr.md) et conservez `java.management` dans les images
Java personnalisées. Le serveur et la console embarquent déjà ce fournisseur.
Un pair sans fournisseur ou d’une version antérieure qui ignore cette requête apparaît
sans mesure. Une demande Java sans fournisseur échoue sans affecter les opérations de map.

Aucune collecte périodique n’est lancée par le cœur. Chaque page ouverte
interroge uniquement la JVM du membre sélectionné. Chaque membre
réutilise son relevé pendant une seconde et une requête distante expire après
une seconde. Un serveur ou une console traite au plus huit demandes par seconde
et huit simultanément sur cette route. Un code HTTP 429 invite à réduire le
nombre d’onglets. Un code 503 signale une JVM indisponible ou une génération
périmée. Aucun nom de map, argument de lancement ou contenu de donnée ne
figure dans la réponse.
