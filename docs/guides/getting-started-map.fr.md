[Guide de Legio](../README.fr.md) / Map · [English](getting-started-map.md)

<!-- À garder synchronisé avec getting-started-map.md. -->

# Premiers pas avec une map distribuée

Une commande arrive sur le membre A. Le membre B la lit puis l’expédie. Vous allez vérifier que A voit le changement et qu’une seconde création ne remplace pas la commande.

## 1. Lancer la démo

Avec un JDK 25, ouvrez un terminal à la racine du [dépôt Legio](https://github.com/fg1nc/legio). Sous Windows, remplacez `./gradlew` par `gradlew.bat`. La démo lance deux membres locaux dans la même JVM et les ferme à la fin. Elle fonctionne sans Docker.

```bash
./gradlew demo -Pdemo=map
```

Dans la sortie, cherchez `node 2 reads A-42`, puis `node 1 reads status SHIPPED`. Les deux membres incrémentent aussi quatre compteurs. Le total attendu est 400, soit 200 ajouts par membre.

## 2. Partager une map en Java

Le nom `orders` désigne la même map sur les deux membres. `memberMap` fournit une vue locale de cette map distribuée. Pour essayer les opérations une à une, préparez les bibliothèques et un dossier de travail dans un terminal macOS ou Linux.

```bash
./gradlew :legio-examples:installDist
cp_legio="$PWD/legio-examples/build/install/legio-demo/lib/*"
cd "$(mktemp -d)"
```

Enregistrez ce code dans `SharedMap.java` dans ce dossier. Le programme utilise `DemoCluster`, un utilitaire des exemples de Legio qui choisit deux ports libres sur `127.0.0.1`.

```java
import io.fginc.legio.examples.DemoCluster;
import java.util.Map;

public class SharedMap {
    public static void main(String[] args) {
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);

            Map<String, String> first = a.memberMap("orders");
            Map<String, String> second = b.memberMap("orders");
            first.put("A-42", "OPEN");
            System.out.println(second.get("A-42"));
            second.putIfAbsent("A-42", "CANCELLED");
            System.out.println(first.get("A-42"));
            second.replace("A-42", "OPEN", "SHIPPED");
            System.out.println(first.get("A-42"));
        }
    }
}
```

Compilez et lancez le programme dans le même terminal.

```bash
javac -cp "$cp_legio" SharedMap.java
java -Dlogback.configurationFile=legio-examples-logback.xml -cp ".:$cp_legio" SharedMap
```

Résultat attendu

```text
OPEN
OPEN
SHIPPED
```

## 3. Vérifier les opérations

1. A enregistre `OPEN` sous la clé `A-42`. B lit cette valeur avec `get`.
2. B tente `putIfAbsent`. La clé existe déjà, donc A lit encore `OPEN`.
3. B demande de remplacer `OPEN` par `SHIPPED`. La comparaison et l’écriture sont atomiques pour cette clé. A lit `SHIPPED`.

**À essayer.** Dans `replace`, remplacez la valeur attendue `OPEN` par `CANCELLED`. Recompilez et relancez. La dernière ligne devient `OPEN` car l’état attendu ne correspond pas.

[Code de la démo](../../legio-examples/src/main/java/io/fginc/legio/examples/map/MapDemo.java) · [Choisir le niveau de cohérence](data.fr.md) · [Calculer π](getting-started-compute.fr.md)
