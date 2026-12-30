# Legio

[![Build](https://github.com/fg1nc/legio/actions/workflows/build.yml/badge.svg)](https://github.com/fg1nc/legio/actions/workflows/build.yml)

Legio est une grille de données et de calcul distribuée pour la JVM. Elle répartit les entrées
d’une map entre plusieurs serveurs et en conserve des copies sur d’autres membres du cluster.

[Documentation](https://docs.getlegio.dev/) · [Référence complète](REFERENCE.md) · [Licence Apache 2.0](LICENSE)

## Démarrage rapide — une map partagée

Écrivez `bonjour → monde` sur le premier serveur, relisez la valeur depuis le second
et retrouvez-la dans la console web **Legio Observatory**.

### 1. Lancer deux serveurs et une console

Téléchargez et décompressez [legio-server et legio-console 0.9.0](https://github.com/fg1nc/legio/releases/tag/v0.9.0).
Java est inclus. Placez les [lanceurs de votre système](REFERENCE.md#paquets-avec-java-inclus)
dans le `PATH` ou utilisez leur chemin complet.

Sur la même machine, lancez chaque commande dans un terminal distinct. Attendez que le
premier serveur soit prêt avant de lancer les deux autres commandes.

```sh
legio-server --port=5701 --http-port=8080 --seeds=127.0.0.1:5701
legio-server --port=5702 --http-port=8081 --seeds=127.0.0.1:5701
legio-console --ui --seeds=127.0.0.1:5701
```

La console ouvre le navigateur et affiche aussi le lien de connexion dans le terminal.
Dans **Membres**, vérifiez que les deux serveurs et la console sont `ALIVE`.
Seuls les deux serveurs stockent les données.

### 2. Ajouter le client Java

Dans un dossier vide, utilisez un JDK 17 ou plus récent et choisissez Gradle ou Maven 3.9.9+.
Si la version `0.9.0` manque encore dans [le dépôt public](https://maven.getlegio.dev/io/fginc/legio/legio-nuntius/maven-metadata.xml),
[installez le client localement](REFERENCE.md#installer-le-client-localement).

**Gradle** · `build.gradle.kts`

```kotlin
plugins { application }
repositories { maven { url = uri("https://maven.getlegio.dev") } }
dependencies { implementation("io.fginc.legio:legio-nuntius:0.9.0") }
application { mainClass.set("Demo") }
```

**Maven** · `pom.xml`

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
      <version>0.9.0</version>
    </dependency>
  </dependencies>
</project>
```

### 3. Écrire sur un serveur et lire sur l’autre

Créez `src/main/java/Demo.java`. Le client HTTP Nuntius accède à la même map
`salutations` par les deux serveurs sans rejoindre le cluster.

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

Lancez `gradle run` ou `mvn compile exec:java -Dexec.mainClass=Demo`.
Le programme affiche **`monde`**. Dans Observatory, ouvrez **Données → Maps → salutations**
pour retrouver la clé `bonjour`. Dans le terminal de la console, `get salutations bonjour`
renvoie aussi `monde`.

<a id="dépendance-gradle-et-publication"></a>

[Autres dépôts Maven et publication](REFERENCE.md#dépendance-gradle-et-publication) · [Guides](docs/README.md) · [Exemples](legio-examples/README.md)
