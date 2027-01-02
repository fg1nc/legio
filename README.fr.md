<!-- À garder synchronisé avec README.md. -->

# Legio

[![Build](https://github.com/fg1nc/legio/actions/workflows/build.yml/badge.svg)](https://github.com/fg1nc/legio/actions/workflows/build.yml)
[![Version](https://img.shields.io/github/v/release/fg1nc/legio?include_prereleases&label=version)](https://github.com/fg1nc/legio/releases)
[![Licence](https://img.shields.io/badge/licence-Apache%202.0-blue.svg)](LICENSE)
[![Documentation](https://img.shields.io/badge/docs-docs.getlegio.dev-blue.svg)](https://docs.getlegio.dev/)

**Une grille de données et de calcul distribuée pour la JVM.** Legio répartit les entrées d’une map
entre plusieurs serveurs, en conserve des copies sur d’autres membres et exécute vos calculs au plus
près des données. Le cœur fonctionne avec un JDK 25, sans dépendance externe.

**[Lire la documentation →](https://docs.getlegio.dev/)** · [English](README.md) · [Exemples](docs/examples/demos.fr.md) · [Feuille de route](docs/ROADMAP.fr.md)

![Legio Observatory, la console web servie par chaque serveur](docs/images/observatory-clair.jpg)

> **Bêta publique 0.10.0.** Les API et les formats peuvent encore évoluer.

## Démarrer

Vous utilisez déjà Legio ? Pour [passer de la 0.10.0 à la 0.11.0](docs/guides/upgrade.fr.md),
sauvegardez vos données et prévoyez un arrêt complet du cluster.

Il vous faut Docker. Deux serveurs démarrent sur votre machine. Chacun sert l’API HTTP et la console web.

**1. Lancer un cluster**

```sh
curl -fsSLO https://raw.githubusercontent.com/fg1nc/legio/main/docker/quickstart.yaml
docker compose -f quickstart.yaml up -d --wait
```

**2. Écrire sur un serveur, lire sur l’autre**

```sh
curl -X PUT --data monde http://localhost:8080/maps/salutations/bonjour
curl http://localhost:8081/maps/salutations/bonjour
```

La seconde commande affiche `monde`.

**3. Observer le cluster**

Ouvrez <http://localhost:8080/>. **Legio Observatory** liste les deux serveurs dans **Membres**
et montre la clé `bonjour` dans **Données → Maps → salutations**.

**4. Arrêter un serveur**

```sh
docker compose -f quickstart.yaml stop server-1
curl http://localhost:8081/maps/salutations/bonjour
```

La valeur est toujours `monde` : l’autre serveur en détenait une copie. Pour tout arrêter,
lancez `docker compose -f quickstart.yaml down`.

<details>
<summary>Sans Docker</summary>

Téléchargez et décompressez [legio-server et legio-console 0.10.0](https://github.com/fg1nc/legio/releases/tag/v0.10.0).
Java est inclus. Placez les [lanceurs de votre système](docs/REFERENCE.fr.md#paquets-avec-java-inclus)
dans le `PATH` ou utilisez leur chemin complet.

Lancez chaque commande dans un terminal distinct. Attendez que le premier serveur soit prêt
avant de lancer les deux autres.

```sh
legio-server --port=5701 --http-port=8080 --seeds=127.0.0.1:5701,127.0.0.1:5702
legio-server --port=5702 --http-port=8081 --seeds=127.0.0.1:5701,127.0.0.1:5702
legio-console --ui --seeds=127.0.0.1:5701,127.0.0.1:5702
```

La console ouvre le navigateur et affiche aussi le lien dans son terminal. Les commandes `curl`
de l’étape 2 fonctionnent telles quelles. Dans le terminal de la console, `get salutations bonjour`
renvoie aussi `monde`.

</details>

## Premiers pas en Java

Avec un JDK 25, lancez ces commandes à la racine du dépôt. Chaque démo ouvre deux membres locaux dans la même JVM, puis les ferme. Vous pouvez les essayer sans Docker.

### Map · Partager une commande

```bash
./gradlew demo -Pdemo=map
```

Un membre écrit la commande `A-42` et l’autre la lit dans la map `orders`. Quand le second l’expédie, le premier lit `SHIPPED`. Les deux membres incrémentent ensuite quatre compteurs pour un total de 400.

[Écrire votre première map en Java](docs/guides/getting-started-map.fr.md)

### Compute · Estimer π par Monte-Carlo

```bash
./gradlew demo -Pdemo=batch-monte-carlo
```

Deux membres testent un million de points du carré unité. Avec la graine `2026`, 784 953 vérifient `x² + y² ≤ 1`. Le quart de disque occupe une fraction π/4 du carré, donc **π ≈ 4 × 784 953 / 1 000 000 = 3,139812**. La démo vérifie le compteur par un calcul séquentiel.

[Écrire le calcul distribué en Java](docs/guides/getting-started-compute.fr.md)

## Utiliser Legio depuis Java

Pour interroger les maps publiées depuis DBeaver ou Java, essayez le [pilote JDBC](legio-jdbc/README.fr.md)
en développement pour la 0.11.0. Il requiert le [service JDBC facultatif](legio-jdbc-server/README.fr.md).
Le serveur peut également autoriser les écritures par clé primaire sur les tables gérées.

En 0.10.0, une application accède au cluster de deux façons.

| Usage | Point d’entrée | Java | Dépendance |
| --- | --- | --- | --- |
| Rejoindre le cluster comme membre | [`LegioNode.start()`](legio-core/README.fr.md) | 25+ | `io.fginc.legio:legio` |
| Contacter un serveur par HTTP sans rejoindre le cluster | [`Nuntius.connect(uri, token)`](legio-nuntius/README.fr.md) | 17+ | `io.fginc.legio:legio-nuntius` |

Une fois le cluster de démarrage lancé, le client HTTP demande un JDK 17 ou plus récent et trois
fichiers dans un dossier vide. La version 0.10.0 vient du
[dépôt Maven public](https://maven.getlegio.dev/io/fginc/legio/legio-nuntius/maven-metadata.xml), sans jeton GitHub.

`build.gradle.kts`

```kotlin
plugins { application }
repositories { maven { url = uri("https://maven.getlegio.dev") } }
dependencies { implementation("io.fginc.legio:legio-nuntius:0.10.0") }
application { mainClass.set("Demo") }
```

`src/main/java/Demo.java`

```java
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;

public class Demo {
    public static void main(String[] args) {
        try (var premier = Nuntius.connect(URI.create("http://127.0.0.1:8080"));
             var second = Nuntius.connect(URI.create("http://127.0.0.1:8081"))) {
            premier.map("salutations").put("bonjour", "monde");
            System.out.println(second.map("salutations").get("bonjour"));
        }
    }
}
```

Lancez `gradle run`. Le programme affiche `monde`.

<details>
<summary>Avec Maven 3.9.9 ou plus récent</summary>

`pom.xml`

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>demo</groupId>
  <artifactId>demo-legio</artifactId>
  <version>1.0</version>
  <properties>
    <maven.compiler.release>17</maven.compiler.release>
  </properties>
  <repositories>
    <repository>
      <id>legio</id>
      <url>https://maven.getlegio.dev</url>
    </repository>
  </repositories>
  <dependencies>
    <dependency>
      <groupId>io.fginc.legio</groupId>
      <artifactId>legio-nuntius</artifactId>
      <version>0.10.0</version>
    </dependency>
  </dependencies>
</project>
```

Lancez `mvn compile exec:java -Dexec.mainClass=Demo`.

</details>

<a id="dépendance-gradle-et-publication"></a>

[Autres dépôts Maven et publication](docs/REFERENCE.fr.md#dépendance-gradle-et-publication)

## Ce que vous obtenez

- **Des maps répliquées.** 271 partitions, une copie de secours par défaut, un placement qui tient compte des hôtes, des racks et des zones, une persistance facultative.
- **Aucun nœud spécial.** Les membres se sondent entre eux. Si l’un d’eux disparaît, une copie de secours prend le relais et une nouvelle copie est créée.
- **Le calcul près des données.** Tâches, lots et Datasets, requêtes SQL, connecteurs CSV, Parquet et JDBC.
- **Le streaming.** Des flux exécutés sur le cluster, avec un connecteur Kafka.
- **La sécurité.** Secret de cluster, TLS entre membres, nœuds approuvés, chiffrement AES-256-GCM côté client.
- **L’exploitation.** Observatory, une ligne de commande, un chart Helm, et les métriques, logs et traces dans Grafana.
- **Votre environnement.** Starter Spring Boot, JCache, client Python et exemples HTTP en six langages.

## Pour aller plus loin

| Je veux… | À lire |
| --- | --- |
| détailler chaque étape du premier cluster | [Premier cluster](docs/guides/getting-started.fr.md) |
| suivre les guides | [docs.getlegio.dev](https://docs.getlegio.dev/) ou l’[index des guides](docs/README.fr.md) |
| lancer les démos | [Exemples](docs/examples/demos.fr.md) |
| choisir les modules de mon application | [Modules](docs/guides/modules.fr.md) |
| distribuer un calcul | [Calcul et streaming](docs/guides/compute.fr.md) |
| déployer sur Kubernetes | [Kubernetes](docs/guides/kubernetes.fr.md) et le [chart Helm](charts/legio/README.fr.md) |
| retrouver une option ou une commande | [Référence](docs/REFERENCE.fr.md) |
| comprendre la conception | [Architecture](docs/ARCHITECTURE.fr.md) |
| voir ce qui a changé et ce qui arrive | [Journal des versions](docs/CHANGELOG.fr.md) et [feuille de route](docs/ROADMAP.fr.md) |
| savoir ce qui est gratuit et ce qui est payant | [Legio Community](docs/COMMUNITY.fr.md) |
| construire depuis les sources et contribuer | [Contribuer](docs/CONTRIBUTING.fr.md) |
| signaler un problème de sécurité | [Politique de sécurité](docs/SECURITY.fr.md) |

Legio est publié sous [licence Apache 2.0](LICENSE). Il est écrit en grande partie avec des agents d’IA :
[comment, et ce que vous pouvez vérifier](docs/CONTRIBUTING.fr.md#comment-legio-est-écrit).
