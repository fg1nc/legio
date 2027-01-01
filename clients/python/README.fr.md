<!-- À garder synchronisé avec README.md. -->

# Legio Client

[English](README.md)

Deux clients synchrones pour un serveur Legio accessible en HTTP ou HTTPS.
Python 3.10 ou plus récent suffit côté client. Aucune dépendance à l’exécution.

- **Nuntius** reprend les opérations du client Java, avec les noms Python en `snake_case`.
- **Legio** utilise le protocole versionné HTTP v1 pour les maps de chaînes.

## Installation

Dans un environnement virtuel, lancez `python -m pip install ./clients/python` depuis
la racine du dépôt. Vous pouvez aussi télécharger la wheel d’une release GitHub et l’installer
avec `python -m pip install chemin/vers/fichier.whl`. Vérifiez la version installée avec `python -m pip show legio-client`.

## Nuntius

Sur un serveur de démonstration et avec le droit `rw=cities`, cet exemple crée une entrée
si elle est absente, lit sa valeur, puis retire uniquement la clé créée par l’exemple.

```python
import os
from uuid import uuid4
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    cities = client.map("cities", consistency="AVAILABLE")
    key = str(uuid4())
    if cities.put_if_absent(key, "Paris"):
        print(cities.get(key))     # Paris
        print(cities.remove(key))  # Paris
        print(cities.get(key))     # None
```

Les méthodes suivent le client Java en `snake_case`. Les services rendent des valeurs Python.
`client.reports()` regroupe les documents détaillés du serveur. Par exemple,
`client.reports().info("TEXT")` rend le tableau et `client.reports().info("JSON")` rend la chaîne JSON.
Pour manipuler les données directement, préférez `client.observe().info()`.

```python
import os
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    travaux = client.queue("jobs", 32)
    if travaux.offer("lot 42"):
        print(travaux.poll(wait_millis=500))
    print(client.counter("lots").increment_and_get())
    vue = client.observe().info()
    print(vue.state, vue.local().uuid)
    for ligne in client.observe().page("cities", filter="fr", limit=20).rows:
        print(ligne.key, ligne.value)
```

| Domaine | Méthodes |
| --- | --- |
| Maps | `map`, `replicated_map` |
| Sur une map partitionnée | `name`, `get`, `put`, `remove`, `contains_key`, `put_if_absent`, `set_ttl`, `replace`, `size`, `put_all`, `get_all`, `remove_all`, `execute_on_entries`, `page`, `clear`, `add_entry_listener`, `follow`, `evict`, `evict_all`, `put_transient`, `flush`, `load_all` |
| Sur une map répliquée | `name`, `get`, `put`, `remove`, `contains_key`, `size`, `clear`, `add_entry_listener` |
| Compteurs et ensembles | `counter(name)` avec `get`, `add_and_get`, `increment_and_get`, `decrement_and_get`, `subtract_and_get`, `get_and_add`, `get_and_increment`, `get_and_decrement`, `get_and_subtract`, `session`, `crdt_set(name)` avec `add`, `remove`, `contains`, `size`, `values`, `add_item_listener`, ainsi que `next_id()` |
| Plusieurs valeurs par clé | `multi_map(name)` avec `name`, `add`, `values`, `count`, `remove`, `remove_all` |
| Référence atomique | `atomic_reference(name, codec)` avec `get`, `set`, `get_and_set`, `compare_and_set` |
| Compte à rebours | `count_down_latch(name)` avec `try_set_count`, `count_down`, `get_count`, `wait` |
| Objets du cluster | `objects()` avec `list`, `statistics`, `destroy` |
| Files et événements | `queue(name, capacity)` avec `offer`, `peek`, `poll`, `size`, `add_item_listener` et `topic(name, capacity)` avec `publish`, `publish_all`, `publish_async`, `publish_all_async`, `subscribe`, `add_message_listener`, ainsi que `watch` |
| Journal circulaire | `ring_buffer(name, capacity)` avec `name`, `capacity`, `add`, `read`, `read_one`, `bounds` |
| Liste ordonnée | `list(name)` avec `name`, `add`, `insert`, `get`, `set`, `remove`, `size`, `page` |
| Observation | `observe()` avec `info`, `cluster_info`, `jvm_info`, `maintenance_status`, `persistence`, `route`, `stats`, `indexes`, `map_names`, `maps`, `page` |
| Administration | `admin()` avec `deploy`, `set_cluster_state`, `set_attribute`, `backup_maps`, `restore_maps`, `accept_data_loss`, `load_all`, `change_index`, `preview_maintenance`, `start_maintenance`, `resume_member`, `shutdown_after_maintenance` |
| Rapports du cluster | `reports()` avec `info`, `cluster`, `attribute`, `persistence`, `maintenance`, `restart`, `datasets`, `outcome` |
| Workflows en YAML | `workflows()` avec `check`, `submit`, `status` |
| Fichiers | `file_trees()`, `files(tree)` avec `list`, `directory`, `stat`, `preview`, `create_directories`, `move`, `delete`, `upload`, `download` |
| Calcul | `compute`, `open_session` |
| Opérations du serveur | `capabilities` |
| Fin de session | `close` ou bloc `with` |

Sur la vue de map, `put` et `remove(key)` renvoient la valeur précédente ou `None`.
Une chaîne vide reste une chaîne vide. Avec `put(key, value, ttl_millis=0)`,
l’entrée ne périme pas. Omettre ce paramètre applique le réglage de la map.
Les écritures conditionnelles et la durée de vie (`ttl_millis`) concernent les maps partitionnées.
`put_if_absent(key, value, ttl_millis)` insère avec une durée de vie. Une valeur présente garde la sienne.
Un serveur antérieur à la 0.10.0 ne connaît pas cette opération : l’appel lève `UnsupportedCapability` et rien
n’est écrit. Pour le savoir avant, cherchez `MAP_PUT_IF_ABSENT_TTL` dans `client.capabilities()`.
Avec `max_idle_millis`, `put` et `put_if_absent` fixent aussi l’inactivité admise pour cette entrée. Donnez les deux
durées : l’entrée périme à la première atteinte et 0 désactive l’une ou l’autre. `set_ttl(key, ttl_millis)` change la
durée de vie sans envoyer la valeur, renvoie `False` si l’entrée est absente ou périmée, et 0 retire l’échéance.
Ces opérations demandent au serveur `MAP_MAX_IDLE` et `MAP_SET_TTL`, avec la même exception s’il ne les a pas.
`remove_all(where="this = 'closed'")` et `execute_on_entries(Processor("SET", "closed"), "this = 'paid'")` agissent sur
les entrées qui vérifient un prédicat, trouvées par le serveur, et renvoient leur nombre. Elles demandent les droits de
l’opérateur, ainsi que `MAP_REMOVE_ALL_PREDICATE` et `MAP_EXECUTE_ON_ENTRIES`. Chaque entrée change de façon atomique,
pas l’ensemble : après une erreur 503 ou une coupure, une partie a pu être faite et rien n’est renvoyé.

Pour une map placée devant une base de données, `evict(key)` et `evict_all()` libèrent la mémoire sans rien supprimer
dans la base, `put_transient(key, value, ttl_millis)` écrit une valeur que la base ne reçoit pas,
`load_all(keys, replace_existing)` lit jusqu’à 64 clés dans la base et `flush()` y envoie les écritures en attente.
Un `flush()` refusé lève `LegioError` : les écritures non stockées restent en attente. `evict_all` et `flush` demandent
le jeton opérateur. Le serveur doit avoir `MAP_EVICT`, `MAP_PUT_TRANSIENT`, `MAP_LOAD_KEYS` et `MAP_FLUSH`.

De même, `offer(value, wait_millis)` sur une file demande `QUEUE_OFFER_WAIT`, `contains` et `size` sur un ensemble
demandent `SET_CONTAINS` et `SET_SIZE`, `publish_all` sur un topic demande `TOPIC_PUBLISH_ALL`. L’attente d’une file va de 0 à 300 000 ms.
`counter(name).session()` relit toujours ses propres changements et ne recule pas quand le client change de serveur.
Elle demande `COUNTER_SESSION`. Si aucun serveur joignable n’en a vu autant, elle lève `StaleReplica` sans rien changer.
`restart()` repart de la copie trouvée, sans toucher au total. Un compteur rend toujours le
[total d’une copie](../../docs/reference/services.fr.md#compteurs-et-sessions), jamais celui du cluster.
`multi_map(name)` associe plusieurs valeurs distinctes à une clé, dans leur ordre d’ajout. `add` renvoie `False`
si la valeur est déjà là et lève `LegioError` 409 si la clé est pleine : 10 000 valeurs ou 1 Mio de texte.
`multi_map` demande la capacité `MULTIMAP`, avec la même exception sur un serveur antérieur à la 0.10.0.
Voir [ses garanties](../../docs/reference/multimap.fr.md).
`ring_buffer(name, capacity)` garde les derniers éléments et les rend par numéro de séquence. `read(position, limit)`
renvoie un lot dont `next` est la position suivante, et lève `SequenceGone` si des éléments manquent à cette position.
Il demande la capacité `RINGBUFFER`. Voir [ses garanties](../../docs/reference/ring-buffer.fr.md).
`list(name)` garde des éléments dans l’ordre, doublons compris. `insert(index, element)` décale les suivants et `page(cursor, limit)`
renvoie des éléments et `next`, le curseur de la page suivante, `None` à la fin. `LegioError` 416 signale un indice que la liste n’a pas,
409 une liste pleine ou, pour `page`, des éléments qui ont changé de place : recommencez à la première page.
Elle demande la capacité `LIST`. Voir [ses garanties](../../docs/reference/list.fr.md).
Une file vide renvoie `None` pour `peek()` et `poll()`. Une interruption réseau peut laisser
le résultat d’une écriture incertain. Le client ne la relance pas automatiquement.

Une référence atomique garde une seule valeur, `None` tant que rien n’est écrit, sur les membres CP du
cluster. Elle demande le jeton opérateur. `compare_and_set(expected, update)` compare les octets encodés :
tous les utilisateurs d’une référence partagent un codec déterministe. La valeur encodée tient en 64 Kio.
Une écriture en échec a pu s’appliquer, une fois, sauf si `error.code` vaut `nothing_changed`. Relisez la
valeur avant de recommencer. Un serveur sans `ATOMIC_REFERENCE` lève `UnsupportedCapability`.

```python
import os
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    actif = client.atomic_reference("tarif-actif")
    print(actif.compare_and_set(None, "2026-12"))  # True pour un seul appelant
    print(actif.get())
```

Un compte à rebours garde un nombre sur les membres CP du cluster et libère tous ceux qui attendent
quand il arrive à zéro. Il demande le jeton opérateur. Fixez ce nombre avec `try_set_count` avant d’attendre :
sans cela il vaut zéro et `wait` rend `True` aussitôt. `wait(timeout_millis)`, l’équivalent de `await` en Java,
va de 0 à 300 000 ms et rend `False` une fois ce délai passé. Un `count_down` en échec a pu compter, une fois,
sauf si `error.code` vaut `nothing_changed` : ne le rejouez pas, il compterait pour quelqu’un d’autre.
Un serveur sans `COUNT_DOWN_LATCH` lève `UnsupportedCapability`.
Voir [ses garanties](../../docs/reference/cluster.fr.md#comptes-à-rebours).

```python
with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    chargement = client.count_down_latch("chargement-2026-12-31")
    chargement.try_set_count(3)  # avant le départ des trois tâches
    # chaque tâche, une fois, à la fin de son travail :
    chargement.count_down()
    # qui a besoin des trois résultats :
    if not chargement.wait(timeout_millis=300_000):
        print("une tâche est en retard")
```

`objects()` liste, mesure et détruit les objets de tout type, avec le jeton opérateur. `list(type)` donne un
inventaire dont `complete` vaut `False` si une partie du cluster n’a pas répondu. `statistics(type, name)`
sépare les mesures du cluster de celles du seul membre qui répond. `destroy(type, name)` porte sur le nom
exact, est définitif et peut être rappelé. Il lève une erreur 409 si un verrou ou des permis sont détenus,
ou si un compte à rebours n’est pas à zéro.
Voir [ce que devient un objet détruit](../../docs/reference/objects.fr.md).

```python
import os
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    objets = client.objects()
    for objet in objets.list("queue").objects:
        print(objet.name, objets.statistics("queue", objet.name).cluster["elements"])
    print(objets.destroy("queue", "essai"))  # True si la file contenait quelque chose
```

Pour une opération de maintenance, utilisez la cible retournée par `vue.local()`.
Elle identifie le membre et la génération du processus. Le serveur vérifie les droits.

```python
with client.topic("actu", 128).subscribe(cursor=-1) as flux:
    evenement = flux.poll()
    if evenement is not None:
        print(evenement.kind, evenement.value, evenement.cursor)
```

Utilisez ce bloc pendant que le client est ouvert. `watch("cities", "FR")` et `subscribe()`
retournent un flux à fermer. `poll()` peut renvoyer `None` pendant une période sans message.
Le curseur d’un topic désigne le prochain message attendu. Le type `LOST` indique une perte.
Après une coupure, la reprise part de la dernière trame complète. Un refus 401 ou 403 arrête la reprise.

`add_entry_listener` appelle une fonction pour chaque changement d’une map, d’une clé ou des entrées d’un
prédicat `where`, filtré par les membres qui détiennent les entrées :

```python
def change(evenement):
    print(evenement.kind, evenement.key, evenement.old_value, evenement.value)

villes = client.map("cities")
with villes.add_entry_listener(change, "FR", on_lost=lambda partition, nombre: relire()):
    attendre()
villes.add_entry_listener(change, where="this = 'Paris'", include_value=False).close()
```

Les fonctions sont appelées une à la fois, sur un thread de l’inscription. `on_lost` signale une perte certaine
ou possible, aussi après une reconnexion (`-1` si le nombre est inconnu) : relisez les entrées suivies. `on_end` reçoit
le refus définitif du serveur, par exemple un jeton retiré. Sans `MAP_ENTRY_LISTENER` dans `client.capabilities()`,
l’appel lève `UnsupportedCapability`. Voir [les règles du prédicat](../../docs/reference/maps.fr.md#une-clé-ou-un-prédicat).

La même méthode existe sur une map répliquée, avec `REPLICATED_ENTRY_LISTENER` : elle suit la copie du serveur
contacté. Une file et un ensemble ont `add_item_listener`, avec `QUEUE_ITEM_LISTENER` et `SET_ITEM_LISTENER`.
La fonction reçoit un `ItemEvent` : `kind` vaut `ADDED` ou `REMOVED`, `value` est l’élément. Ici, `on_lost` reçoit
seulement le nombre. Écouter une file n’en retire rien :

```python
with client.queue("travaux", 1000).add_item_listener(lambda e: print(e.kind, e.value)):
    attendre()
```

Voir [ce que ces événements garantissent](../../docs/reference/services.fr.md#écouter-une-file-ou-un-ensemble).

`follow` donne les entrées qui vérifient un prédicat, puis chacun de leurs changements. Gardez-les par partition :

```python
gardees, en_doute = {}, {}

def entree(partition, cle, valeur):
    gardees.setdefault(partition, {})[cle] = valeur

def sortie(partition, cle):
    for entrees in (gardees, en_doute):
        entrees.get(partition, {}).pop(cle, None)

def perimee(partition):  # -1 : toutes ; relues ensuite
    for p in list(gardees) if partition < 0 else [partition]:
        en_doute[p] = en_doute.get(p, {}) | gardees.pop(p, {})

def chargee(partition, restantes):
    en_doute.pop(partition, None)  # ce qui n’a pas été redonné ne vérifie plus le prédicat
    if restantes == 0:
        print("à jour")

with client.map("orders").follow(
    "this = 'late'", on_entry=entree, on_removed=sortie, on_stale=perimee, on_loaded=chargee
):
    attendre()
```

Après une coupure, `on_stale(-1)` est appelé, puis tout est redonné. Sans `MAP_FOLLOW` dans `client.capabilities()`, l’appel
lève `UnsupportedCapability`. Voir [les limites](../../docs/reference/maps.fr.md#vue-locale-par-requête).

`add_message_listener` appelle une fonction pour chaque message, dans l’ordre des séquences, sur un thread de
l’inscription :

```python
def lire(message):
    print(message.sequence, message.value)
    client.map("lecture").put("actu", str(message.cursor))  # où reprendre après un arrêt du programme

actu = client.topic("actu", 128)
with actu.add_message_listener(lire, on_lost=lambda curseur, nombre: print("manquants :", nombre)):
    envoi = actu.publish_async("bonjour")
    actu.publish_all_async(["un", "deux"])
    print(envoi.result(timeout=5))
    attendre()
```

Sans curseur, l’écoute commence au plus ancien message conservé. Une exception de la fonction va dans le journal
`legio_client` et le message suivant arrive. `on_lost` donne la position après la lacune et le nombre de messages écrasés
ou illisibles, `-1` si ce nombre est inconnu. Après une coupure, l’écoute reprend sur un serveur prêt, à la suite du dernier
message. `on_end` reçoit le refus définitif du serveur.

`publish_async` et `publish_all_async` rendent un `Future`. Les publications d’un même objet `topic` partent une par une,
dans l’ordre des appels. Au-delà de 1024 messages en attente, le `Future` lève `queue.Full` et rien n’est envoyé.
Une fonction posée avec `add_done_callback` tourne sur le thread qui publie : gardez-la courte. Les règles communes
sont dans [Collections et services](../../docs/reference/services.fr.md#écouter-un-topic).

### Maps typées et lots

```python
import os
from legio_client import INTEGER, LONG, Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    stock = client.map("stock", "AVAILABLE", keys=INTEGER, values=LONG)
    stock.put_all({12: 4, 13: 8})
    if stock.replace(12, 4, 3):
        print(stock.get_all([12, 13]))
    page = stock.page(limit=32)
    print(page.items)
    while page.next is not None:
        page = stock.page(page.next, 32)
        print(page.items)
```

Les codecs `TEXT`, `INTEGER`, `LONG` et `UUID_TEXT` ont le même format qu’en Java.
`Codec(encode, decode)` permet une conversion personnalisée déterministe vers une chaîne.
Tous les lecteurs et rédacteurs d’une map doivent employer le même format.
`replace(key, expected, new_value)` et `remove(key, expected)` renvoient un booléen.
Les lots et pages acceptent au plus 64 entrées. Le serveur limite les requêtes groupées à 4 Mio.
Chaque écriture est atomique par clé. Un lot peut être appliqué en partie si une erreur survient.
Les opérations asynchrones de Java (`getAsync`, `putAsync`…) n’ont pas d’équivalent : ce client est bloquant et
s’emploie depuis plusieurs threads. Pour lancer plusieurs appels en même temps, utilisez les futurs de la bibliothèque
standard. Le nombre de threads borne alors les requêtes en cours :

```python
from concurrent.futures import ThreadPoolExecutor

with ThreadPoolExecutor(8) as pool:
    lectures = [pool.submit(stock.get, produit) for produit in (12, 13)]
    print([lecture.result() for lecture in lectures])
```

Pour parcourir les entrées, lisez la première page avec `stock.page(limit=32)`.
Tant que `page.next` vaut autre chose que `None`, appelez `stock.page(page.next, 32)`
pour lire la suite. Pour filtrer avec un décalage, utilisez
`observe().page(nom, filter="fr", offset=0, limit=50)`.
Cette vue renvoie des descriptions, avec `columns="KEYS"` pour les clés seules et
`kind="REPLICATED"` pour une réplique. Le total `matched` vaut `None` si le filtrage
s’arrête avant la fin. Les droits s’appliquent aussi à `observe().maps()`.
`replicated_map("tarifs", keys=INTEGER, values=LONG)` lit la copie locale du serveur,
avec propagation asynchrone. Les opérations conditionnelles, les lots et les pages à curseur
sont réservés aux maps partitionnées. La vue `ReplicatedMap` propose `name`, `get`, `put`,
`remove`, `contains_key`, `size` et `clear`. Son interface exclut les méthodes de lot et le TTL.

`crdt_set(nom, INTEGER)`, `queue(nom, 32, codec=INTEGER)`, `topic(nom, 128, codec=INTEGER)`,
`ring_buffer(nom, 1000, codec=INTEGER)` et `list(nom, INTEGER)` utilisent les mêmes codecs.
`poll()` retire l’élément même si le codec ne sait pas le lire.

### Calcul distant et coordination

```python
import os
from legio_client import Nuntius, Query

with Nuntius(token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    calcul = client.compute()
    plan = Query("cities", "this = 'Paris'", ["__key"])
    page = calcul.query(plan)
    while True:
        for ligne in page.rows:
            print(ligne.values[0].value)
        if page.next is None:
            break
        page = calcul.query(plan, cursor=page.next)
    print(calcul.count("cities", "DISTINCT").count)
    # Serveur avec trois membres CP ou plus
    with client.open_session(lease_millis=30_000) as session:
        print(session.add_and_get("visites", 1))
```

`compute()` regroupe `applications()`, `undeploy(id)`, `query(plan)`,
`jobs()`, les opérations par identifiant et les comptages de datasets. Les retours sont
typés. Le déploiement du JAR reste une opération privilégiée distincte. Les plans et
leurs limites sont [communs avec Java](../../legio-api/README.fr.md#calcul-et-coordination).

Chaque session possède ses propres verrous et permis. Les durées sont en millisecondes.
`increase_permits(nom, n)` et `reduce_permits(nom, n)` changent les permis d’un sémaphore, `drain_permits(nom)` prend ceux qui
sont libres. Un changement hors bornes lève `LegioError` avec le statut 409. Un serveur sans `CP_SEMAPHORE_PERMITS` lève
`UnsupportedCapability`. Voir [les bornes et les échecs](../../docs/reference/cluster.fr.md#permis-des-sémaphores).
`session.map(nom, INTEGER, LONG)` donne une vue typée d’une map CP, dont `update` prépare une étape de `transact`.
`put_if_absent(clé, valeur)` renvoie `None` si l’appel a créé l’entrée, ou la valeur déjà présente. `set` et `delete`
écrivent sans lire ni renvoyer l’ancienne valeur. Les trois existent aussi sur la session (`map_put_if_absent`, `map_set`,
`map_delete`), et un serveur sans `CP_MAP_WRITES` lève `UnsupportedCapability`.
Voir [les écritures d’une map CP](../../docs/reference/cluster.fr.md#maps-cp-et-transactions).
`try_lock` renvoie zéro en cas de délai dépassé. Fournir tout jeton positif à la
ressource protégée, qui doit rejeter les jetons périmés. Appeler `renew()` avant la fin
du bail pendant les pauses. Après `SessionLost`, abandonner les jetons et la session.

### Retrouver un calcul après déconnexion

```python
import os
from legio_client import Nuntius, Task

jeton = os.environ["LEGIO_HTTP_TOKEN"]
with Nuntius(os.environ["LEGIO_SERVER"], token=jeton) as client:
    recu = client.compute().submit_detached(
        "cloture-42", Task("finance-v1", "finance.Total"),
        readers=["matin"], controllers=["exploitation"], retention_millis=21_600_000,
    )
    print(recu.id, recu.accepted_at, recu.created)

# Dans un autre processus, sur le membre nommé matin
with Nuntius(os.environ["LEGIO_MORNING_URL"], token=jeton) as client:
    calcul = client.compute()
    suivi = calcul.job("cloture-42")
    if suivi and suivi.state == "SUCCEEDED":
        resultat = calcul.result(suivi.id)
        if resultat.output_map:
            print(resultat.output_map, resultat.entries)
        else:
            print(resultat.value)
```

Les droits désignent des membres du cluster. Si `SubmissionUnknown` est levée,
répéter exactement la même demande pour retrouver le reçu d’origine.
Un identifiant déjà pris par une autre définition donne `LegioError` 409.
Une lecture après expiration donne `LegioError` 410. Le résultat d’un calcul en échec donne
`LegioError` 409 avec l’erreur du calcul. La conservation par défaut est
de 24 h à compter du succès. `cancel` conserve l’identifiant. `remove_job` le libère
et retire également les services ou tâches périodiques. Voir les
[garanties et limites communes](../../legio-api/README.fr.md#calcul-détaché).

Les [tâches durables](../../docs/reference/compute.fr.md#tâches-durables) utilisent leurs propres
méthodes : `submit_task`, `task_status`, `read_result`, `cancel_task`, `release_result` et
`take_result`. Si `TaskUnknown` est levée, une annulation, une libération ou un retrait a pu
aboutir : lire `task_status` avant de recommencer. Un serveur sans `DURABLE_TASKS` lève
`UnsupportedCapability`.

### Planifier une tâche

```python
import os
from legio_client import Nuntius, Schedule, Task

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    calcul = client.compute()
    total = Task("finance-v1", "finance.Total")
    calcul.schedule("nuit", "0 1 * * *", total)                        # 01:00 UTC
    calcul.schedule("cours", Schedule.fixed_rate(30_000), total)       # toutes les 30 s
    calcul.schedule("tri", Schedule.fixed_delay(300_000), total)       # 5 min après chaque fin
    calcul.schedule("rappel", Schedule.after(600_000), total)          # une fois, dans 10 min
    for passage in calcul.runs("cours"):
        print(passage.due_millis, passage.result, passage.error)
    calcul.cancel("cours")
```

Les durées sont en millisecondes. `runs(id)` renvoie les dix dernières exécutions d’une tâche périodique.
Un `Schedule` demande `SCHEDULE` et `runs` demande `SCHEDULE_RUNS` dans `client.capabilities()`, sinon l’appel lève
`UnsupportedCapability`. L’expression cron en texte fonctionne avec tous les serveurs. Les
[garanties sont celles de Java](../../docs/reference/compute.fr.md#tâches-différées-et-périodiques).

### Lancer un lot durable

```python
import os
from legio_client import DurableRequest, Nuntius

with Nuntius(os.environ["LEGIO_SERVER"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    calcul = client.compute()
    copie = calcul.freeze_map("positions", "positions/2026-12-24")
    code = calcul.freeze_code(["calcul.jar", "taux.jar"])
    demande = DurableRequest(
        "cloture-42", "exemple.Scenario", 0, 100_000, "resultats-42", code,
        parameters={"graine": "42"}, sources=[copie.name],
    )
    recu = calcul.submit_durable(demande)
    print(recu.id, recu.accepted_at, recu.created)
```

La classe de calcul reste en Java. Voir [son écriture et la configuration des
serveurs](../../legio-batch/README.fr.md#lancer-sans-application-java). Si `SubmissionUnknown` est levée ou
si tous les serveurs s’arrêtent, renvoyer la même demande.

`durable_progress` dit [ce qui est enregistré et ce qu’un arrêt coûterait](../../legio-batch/README.fr.md#suivre-un-lot-et-mesurer-le-risque) :

```python
    suivi = calcul.durable_progress("cloture-42")
    print(suivi.saved, suivi.unsaved, suivi.failed, suivi.protection.margin)
```

### Lancer un workflow décrit dans un fichier

```python
import os
from pathlib import Path
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_SERVER"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    fichier = Path("ventes.yaml").read_text(encoding="utf-8")
    print(client.workflows().submit(fichier, {"day": "2026-12-31"}, "TEXT"))
    print(client.workflows().status("ventes-2026-12-31", "TEXT"))
```

Un fichier à corriger lève `LegioError` avec le statut 400 : son corps JSON donne la ligne et la cause de chaque faute.
Si `SubmissionUnknown` est levée, renvoyer le même fichier. Voir [comment écrire le
fichier](../../docs/guides/workflow-files.fr.md).

## Legio HTTP v1

Sur une map de démonstration `cities`, avec un compte qui possède le droit `rw=cities` :

```python
import os
from legio_client import Legio

with Legio("http://127.0.0.1:8080", token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    client.put("cities", "FR", "Paris")
    print(client.get("cities", "FR"))  # Paris
    print(client.delete("cities", "FR"))  # True
    print(client.get("cities", "FR"))  # None
```

Utilisez HTTPS hors de la machine locale. Le client vérifie le certificat avec les autorités
de confiance du système. Pour un serveur local sans authentification, `Legio()` utilise
`http://127.0.0.1:8080`. La bibliothèque ne lit aucune variable d’environnement elle-même.

### Comportement du protocole v1

- Passez les noms, clés et valeurs directement sous forme de chaînes. Le client encode chaque
  segment du chemin séparément. La clé `"été + /?"` désigne une seule entrée.
- `put` crée ou remplace la valeur et renvoie sa valeur précédente ou `None`. Le serveur accepte au plus
  1 048 576 octets en UTF-8. Une valeur d’un autre type reste intacte et donne HTTP 409.
- `get` préserve les sauts de ligne et les chaînes vides. Seule une clé absente donne `None`.
- `remove` renvoie la valeur supprimée ou `None`.
- `delete` renvoie `True` si la clé a été supprimée, `False` si elle était absente.
- Ces méthodes acceptent le paramètre facultatif `consistency`, par exemple
  `client.get("cities", "FR", consistency="QUORUM")`. Les niveaux sont `ONE`, `QUORUM`, `ALL`
  et `AVAILABLE`. Sans ce paramètre, le serveur applique son réglage par défaut.

## Erreurs

`LegioError.status` contient le statut HTTP et `LegioError.code` le code d’erreur éventuel.
Le texte de la réponse est accessible dans `LegioError.body`. Un jeton invalide donne 401,
un droit insuffisant 403. En v1, si le serveur ne confirme pas le niveau demandé, le client lève `LegioError` avec le code `consistency_not_confirmed`, même après un succès HTTP.

Le client garde ses connexions ouvertes d’un appel à l’autre, au plus huit par serveur, et remplace
celles qui sont restées inactives dix secondes. Gardez donc un même client pour toute la durée du programme,
y compris entre plusieurs threads, puis fermez-le avec `close()` ou un bloc `with`.

Le délai des opérations réseau se règle en secondes
avec `Legio(timeout=15)` ou `Nuntius(timeout=30)`. Nuntius adapte ce délai pour les transferts,
les traitements longs, les flux et les files. Les erreurs réseau de Python, dont `TimeoutError`,
remontent directement hors reprise des flux. Les clients ne suivent aucune redirection
et ne relancent aucune écriture. Seule une lecture (`GET`) est renvoyée, une fois, si le serveur a
fermé la connexion gardée ouverte. Après une coupure, un délai
dépassé ou une erreur 5xx, relisez la clé avant de décider de réécrire. La modification peut déjà
avoir pris effet. Une seule erreur 503 d’une map fait exception : avec le code `unavailable`, rien n’a été écrit.

## Bascule entre serveurs

```python
import os
from legio_client import Nuntius

with Nuntius(["https://a.example", "https://b.example"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    print(client.map("cities").get("FR"))
```

Utilisez des origines de confiance d’un même cluster et du même schéma. Avec une liste,
même à une seule adresse, Nuntius sonde `/health/ready` sans jeton avant chaque nouvel appel.
Le dernier serveur retenu est prioritaire. Seuls les serveurs prêts annonçant
`X-Legio-Protocol: nuntius/1` conviennent. Un refus 401 ou 403 arrête la sélection.
Si tous sont indisponibles ou incompatibles, l’appel lève `ConnectionError`. Le suivant
retente la sélection. Une URL passée comme chaîne conserve la connexion directe sans sonde.

La bascule précède l’envoi. Une écriture interrompue peut avoir abouti et ne sera pas rejouée
sur un autre serveur. Les sessions CP et les flux de `subscribe` et `watch` restent sur le serveur initial.
Ciblez une adresse unique pour les opérations locales et la maintenance d’un nœud précis.
