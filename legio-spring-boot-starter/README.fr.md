<!-- À garder synchronisé avec README.md. -->

# legio-spring-boot-starter

[English](README.md)

Une application Spring Boot peut injecter un nœud `LegioNode` dès le démarrage du contexte.
Le starter démarre par défaut un seul nœud local, sans découverte automatique d’autres nœuds.
À la fermeture du contexte, Spring appelle `LegioNode.close()` pour transférer les partitions
aux autres membres, quitter le cluster et libérer le port et le répertoire du membre.

## Installation et injection

Avec Java 25 et Spring Boot 4.2.1, ajoutez la dépendance dans `build.gradle.kts`.

Utilisez la [version du cluster](../docs/REFERENCE.fr.md#dépendance-gradle-et-publication).

```kotlin
dependencies {
    implementation("io.fginc.legio:legio-spring-boot-starter:$legioVersion")
}
```

Le starter apporte `io.fginc.legio:legio` et `spring-boot-starter`. Seul ce module optionnel
dépend de Spring. Son nom JPMS est `io.fginc.legio.spring.boot`. Pour exécuter l’application
sur le chemin des modules, ajoutez `requires io.fginc.legio.spring.boot;` dans `module-info.java`
et lancez la JVM avec `--add-modules ALL-MODULE-PATH` pour charger les dépendances
des modules automatiques de Spring, dont Commons Logging. Le lancement habituel de
Spring Boot sur le chemin des classes ne demande aucune option supplémentaire.

Dans une application annotée `@SpringBootApplication`, injectez le nœud par constructeur.
Les services du contexte partagent la même instance. Laissez Spring la fermer.

```java
import io.fginc.legio.LegioNode;
import java.util.Map;
import org.springframework.stereotype.Service;

@Service
class Orders {
    private final Map<String, String> statuses;

    Orders(LegioNode node) {
        statuses = node.memberMap("orders");
    }

    void markReady(String id) {
        statuses.put(id, "ready");
    }

    String status(String id) {
        return statuses.get(id);
    }
}
```

## Propriétés

Exemple de configuration pour un premier membre local dans `application.yaml`.

```yaml
legio:
  cluster-name: orders
  port: 5801
  port-auto-increment: false
  data-dir: ./data/member-1
```

Pour démarrer un deuxième membre sur la même machine, conservez le nom du cluster,
choisissez le port `5802` et le répertoire `./data/member-2`, puis ajoutez
`legio.seeds=127.0.0.1:5801`.

| Propriété | Défaut | Effet |
| --- | --- | --- |
| `legio.enabled` | `true` | Active la création automatique du nœud. |
| `legio.cluster-name` | `legio` | Nom commun aux membres du cluster. |
| `legio.bind-address` | `127.0.0.1` | Adresse d’écoute TCP. |
| `legio.port` | `5701` | Premier port TCP essayé. |
| `legio.port-auto-increment` | `true` | Essaie les ports suivants si le premier est occupé. |
| `legio.seeds` | Liste vide | Membres à contacter, liste YAML ou adresses `hôte:port` séparées par des virgules. |
| `legio.multicast` | `false` | Active la découverte par multidiffusion. |
| `legio.backup-count` | `1` | Copies supplémentaires par partition. |
| `legio.data-dir` | `~/.legio/<cluster>/node-<n>` | Répertoire réservé au membre pour retrouver son identité au redémarrage. |
| `legio.cluster-secret` | Aucun | Secret partagé pour authentifier les membres, au moins 16 caractères. |
| `legio.java-serialization-allow` | Liste vide | Classes ou motifs (`com.acme.*`) que la désérialisation Java accepte en plus du JDK et de Legio, par exemple des valeurs `Serializable` mises en cache. |

Spring Boot lie ces propriétés au démarrage. Le starter ne lit pas directement
l’ensemble des variables `LEGIO_*` du cœur. Pour fournir un secret, utilisez par exemple
`legio.cluster-secret=${CLUSTER_SECRET}` dans `application.properties`. Le secret seul
ne chiffre pas les échanges. Pour configurer TLS, fournissez votre propre nœud.

## Cache Spring

Avec `@EnableCaching`, le starter déclare un `CacheManager` adossé à Legio. Les annotations
`@Cacheable`, `@CachePut`, `@CacheEvict` et `@Caching` fonctionnent comme avec Caffeine ou
Hazelcast. Chaque cache est une map Legio nommée `cache.<nom>`. Toutes les instances de
l’application qui rejoignent le même cluster partagent donc ses entrées, conservées avec leurs
copies sur les membres. Un cache proche optionnel sert les lectures répétées depuis la mémoire
de la JVM.

```java
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.stereotype.Service;

@SpringBootApplication
@EnableCaching
class ShopApplication {}

@Service
class Catalog {
    @Cacheable("products")
    Product product(long id) {
        return database.load(id); // une seule fois pour toutes les instances
    }

    @Cacheable(cacheNames = "reports", sync = true)
    Report report(LocalDate day) {
        return database.dailyReport(day); // un seul calcul même sous concurrence
    }

    @CacheEvict(cacheNames = "products", key = "#id")
    void rename(long id, String name) {
        database.rename(id, name);
    }
}
```

```yaml
legio:
  cache:
    defaults:
      time-to-live: 10m
    caches:
      products:
        max-size: 50000
        near-cache:
          enabled: true
      reports:
        time-to-live: 1h
```

| Propriété | Défaut | Effet |
| --- | --- | --- |
| `legio.cache.enabled` | `true` | Déclare le `CacheManager` quand l’application active le cache. |
| `legio.cache.map-prefix` | `cache.` | Préfixe du nom de la map de chaque cache. |
| `legio.cache.allow-null-values` | `true` | Met en cache un résultat `null`. Sinon, le stocker est refusé. |
| `legio.cache.dynamic` | `true` | Crée un cache à sa première utilisation. Avec `false`, seuls les `cache-names` existent. |
| `legio.cache.cache-names` | Liste vide | Caches créés au démarrage. |
| `legio.cache.sync-timeout` | `2m` | Attente maximale d’un calcul `sync = true` mené par un membre toujours présent. Au-delà, un autre membre calcule. |
| `legio.cache.defaults.time-to-live` | Aucune | Durée de vie de chaque entrée après son écriture. |
| `legio.cache.defaults.max-size` | Aucune | Entrées gardées par membre avant l’éviction des moins récemment lues. |
| `legio.cache.defaults.near-cache.enabled` | `false` | Garde dans la JVM les entrées lues. |
| `legio.cache.defaults.near-cache.max-size` | `10000` | Entrées gardées dans la JVM. |
| `legio.cache.defaults.near-cache.time-to-live` | `5m` | Durée maximale d’une entrée dans la JVM. |
| `legio.cache.caches.<nom>.*` | Valeurs par défaut | Mêmes réglages pour un cache, prioritaires sur `defaults`. |

Le cache se désactive avec `legio.cache.enabled=false`. Un `CacheManager` déclaré par
l’application remplace celui du starter. Sans `@EnableCaching`, le starter n’en déclare aucun.

**Sémantique.** `put` écrit avec `set` et la durée de vie du cache. `get(clé, Callable)` et
`@Cacheable(sync = true)` calculent une valeur absente une seule fois pour tout le cluster. Dans la
JVM, les appels simultanés d’une même clé attendent le premier. Entre instances, l’appel qui
enregistre sa réservation de la clé (`putIfAbsent` dans une map compagnon) calcule, les autres
attendent l’écriture de la valeur. `retrieve` répond de façon asynchrone sur un fil virtuel.
Les clés composées `SimpleKey` sont prises en charge. Les valeurs passent par le sérialiseur de
Legio. Les records, les énumérations et les types du JDK n’ont besoin d’aucun réglage. Les autres
objets `Serializable` demandent `legio.java-serialization-allow`.

**Pannes.** Une lecture et `put` se relancent seuls après une réponse perdue. Quand le résultat
d’un `putIfAbsent` reste incertain, le cache relit l’entrée avant de réessayer. Un `evict` dont le
résultat est incertain est relancé. Au pire, il retire une valeur écrite entre-temps. Si le membre
qui calcule une valeur `sync` quitte le cluster, par un arrêt ou une panne, sa réservation est
retirée dès que son départ est connu. Un autre membre calcule alors la valeur. Une réservation
expire aussi après `sync-timeout`, ce qui borne l’attente derrière un membre bloqué. Un calcul plus
long peut donc être lancé deux fois. Si le calcul lève une exception, les appels de la même JVM la
reçoivent. Les autres instances relancent le calcul.

**Métriques.** Avec `spring-boot-cache` et Micrometer, chaque cache publie `cache.gets` (`hit`,
`miss`) et `cache.puts`, comptés par la JVM. Il publie aussi `cache.size` et `cache.evictions` des
entrées détenues par le membre, ainsi que `cache.removals` par `evict` et `cache.loads` des valeurs
calculées dans la JVM. Les caches créés à la demande sont aussi enregistrés.

**Nœud fourni par l’application.** La durée de vie accompagne chaque écriture. Elle s’applique
donc sur tous les nœuds. La taille maximale et le cache proche sont des réglages de map, à donner
au démarrage du nœud : `cacheProperties.mapConfigs().forEach(builder::map)`. Le starter le fait
pour le nœud qu’il démarre.

La démo `./gradlew demo -Pdemo=spring-cache` montre deux instances qui partagent leur cache,
dix appels simultanés pour un seul calcul, l’expiration, une éviction, le cache proche et la
perte d’un membre sans recalcul.

## Fournir son propre nœud

Dès que l’application déclare un bean de type `LegioNode`, le starter lui laisse la main,
y compris pour la configuration et le cycle de vie. Cet exemple utilise la configuration
du cœur par variables d’environnement.

```java
import io.fginc.legio.LegioNode;
import io.fginc.legio.LegioConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class GridConfiguration {
    @Bean(destroyMethod = "close")
    LegioNode applicationNode() {
        return LegioNode.start(LegioConfig.fromEnvironment());
    }
}
```

Si le nœud appartient à un autre composant qui en assure déjà l’arrêt, utilisez
`@Bean(destroyMethod = "")` pour que Spring le laisse ouvert.

## Vérification locale

```sh
./gradlew :legio-spring-boot-starter:check :legio-spring-boot-starter:javadoc
./gradlew :legio-core:dependencies --configuration runtimeClasspath
```

Les tests chargent le starter par le mécanisme de découverte Spring Boot. Ils vérifient
l’injection, le remplacement du nœud, la désactivation, le rejet d’un port invalide,
la connexion à un membre existant et la réouverture sur le même port avec la même identité.
Pour le cache, ils vérifient deux contextes Spring qui partagent leurs entrées, un seul calcul
pour dix appels `sync` simultanés sur deux nœuds, la reprise du calcul après la panne du membre
qui calculait, la durée de vie, `null`, `SimpleKey`, `clear`, le cache proche et les métriques.
Le graphe des dépendances d’exécution du cœur reste vide.
