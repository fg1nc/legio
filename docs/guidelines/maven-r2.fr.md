<!-- À garder synchronisé avec maven-r2.md. -->

# Dépôt Maven public de Legio Community sur Cloudflare R2

[English](maven-r2.md)

Le job `maven-r2` du [workflow Release](../../.github/workflows/release.yml) complète GitHub Packages.
Il reste désactivé tant que la variable de dépôt `R2_MAVEN_BUCKET` est absente.
Il publie les **prochaines** versions finales et candidates après la création de la release GitHub.
Les snapshots, les builds de PR et les reconstructions de la CLI seule n'y écrivent jamais.
Les versions déjà parues ne sont pas recopiées automatiquement.

## Préparer Cloudflare

1. Activer R2 et créer un bucket **Standard** dédié à Community, par exemple `legio-community-maven`,
   dans la juridiction par défaut (point de terminaison S3 global). Conserver les objets des anciennes
   versions sans règle d'expiration. Tout fichier dans ce bucket sera public.
2. Dans **R2 → Manage API Tokens**, créer un jeton **Object Read & Write** limité à ce seul bucket.
   Conserver l'**Access Key ID** et la **Secret Access Key** affichés à la création. Le jeton utilisé
   pour déployer le site Pages ne suffit pas. Relever aussi l'identifiant du compte Cloudflare.
3. Dans les paramètres du bucket, connecter le domaine personnalisé `maven.getlegio.dev` et attendre
   l'activation HTTPS. Garder `r2.dev` désactivé. L'accès public en lecture ne doit exiger ni connexion,
   ni défi interactif pour les requêtes GET et HEAD.
4. Si le cache Cloudflare est activé, exclure `/`, `/index.html`, les chemins contenant `/maven-metadata.xml`
   (y compris les sommes de contrôle) et les réponses 404. Les fichiers versionnés peuvent rester en cache un an.

Le [domaine R2](https://developers.cloudflare.com/r2/buckets/public-buckets/) exige une zone dans le
même compte Cloudflare. Si Gandi héberge le DNS, le CNAME externe utilisé pour la documentation Pages
ne suffit pas. Pour une zone complète, reproduire et vérifier les enregistrements (dont MX et TXT),
préparer la transition DNSSEC si nécessaire, puis changer les serveurs DNS chez Gandi. Le domaine
peut rester enregistré chez Gandi. La [zone partielle](https://developers.cloudflare.com/dns/zone-setups/partial-setup/)
permet de conserver les DNS externes avec une offre Business ou Enterprise.

## Afficher le catalogue à la racine

R2 sert directement [index.html](https://maven.getlegio.dev/index.html). Pour ouvrir aussi
[maven.getlegio.dev](https://maven.getlegio.dev/) sans préciser le fichier, créer une seule fois
une [règle de réécriture d’URL](https://developers.cloudflare.com/rules/transform/url-rewrite/create-dashboard/)
dans la zone `getlegio.dev`, sous **Rules → Overview → Create rule → URL Rewrite Rules**.

1. Choisir **Custom filter expression**, puis saisir
   `(http.host eq "maven.getlegio.dev" and http.request.uri.path eq "/")`.
2. Pour **Path**, choisir **Rewrite to → Static** et saisir `/index.html`.
   Conserver la chaîne de requête et déployer la règle.
3. Après la première publication, vérifier que `/` et `/index.html` renvoient le même HTML.
   Une URL d’artefact inexistant doit toujours renvoyer **404**. Une règle de secours
   générale ferait interpréter du HTML à Maven et Gradle.

## Activer GitHub Actions

Dans `fg1nc/legio`, ouvrir **Settings → Environments → release** pour les secrets.
Un secret de dépôt déjà accessible au job, tel que `CLOUDFLARE_ACCOUNT_ID`, peut être réutilisé.

| Emplacement | Nom | Valeur |
| --- | --- | --- |
| Secret | `CLOUDFLARE_ACCOUNT_ID` | Identifiant du compte, 32 caractères hexadécimaux |
| Secret | `R2_ACCESS_KEY_ID` | Identifiant de la clé S3 |
| Secret | `R2_SECRET_ACCESS_KEY` | Clé secrète S3 |
| Variable **du dépôt** | `R2_MAVEN_BUCKET` | Nom exact du bucket, sans URL ni préfixe |

Ajouter la variable en dernier dans **Settings → Secrets and variables → Actions → Variables**.
GitHub évalue la condition du job avant de charger l'environnement. Pour suspendre les prochaines
publications R2, retirer cette variable. Les artefacts déjà publiés restent disponibles.

## Publication et reprise

Le job `publish` utilise le même appel Gradle pour GitHub Packages et le dépôt local. L'artefact
Actions `maven-repository` conserve ce dernier sept jours. Le job R2 vérifie l'inventaire des modules
publiables et les fichiers avant l'envoi. Il crée les fichiers versionnés uniquement s'ils sont absents.
Un fichier identique permet de reprendre. Un contenu différent au même chemin arrête le job.

Les publications sont sérialisées. Après l'envoi de tous les modules, chaque `maven-metadata.xml`
est fusionné avec les versions distantes, sous condition d'ETag. Les numéros sont triés numériquement.
`latest` inclut les RC, `release` désigne la dernière finale et reste absent tant qu'il n'y en a pas.
Utiliser une version exacte pour garantir le choix du client. Une relance répare aussi les sommes
MD5, SHA-1, SHA-256 et SHA-512. Il n'y a pas de transaction globale entre les objets du bucket.

En cas d'échec, corriger la configuration puis relancer **uniquement le job maven-r2** dans le même
run avant l'expiration de l'artefact. Ne pas recréer le tag ni écraser un fichier en conflit.
Si l'artefact a expiré, retrouver les octets originaux et examiner la publication partielle avant toute
intervention. La compilation peut intégrer un horodatage différent.

## Mise à jour du catalogue

Le workflow [Maven catalogue](../../.github/workflows/maven-catalog.yml) s’exécute après le succès
de `maven-r2`, y compris pour les RC. La fusion initiale et les modifications du catalogue sur
`main` régénèrent aussi la page avec les versions existantes. Pour la reconstruire seule, utiliser
**Actions → Maven catalogue → Run workflow** sur `main`. Les identifiants R2 ci-dessus suffisent.

Le générateur liste les modules sous `io/fginc/legio/` avec `ListObjectsV2`, lit les versions dans
chaque `maven-metadata.xml`, puis lit les descripteurs Gradle `.module`. La date affichée correspond
au dépôt du descripteur dans R2. La version sélectionnée par défaut est la dernière finale du
module ou, à défaut, la dernière RC. Les dépendances d’exécution sont développées pour les modules
Legio uniquement. Les nouveaux modules apparaissent dans **Autres modules** en attendant leur
description dans [modules.json](../../scripts/release/catalog/modules.json).

La génération partage la file de publication R2 et ne remplace que `index.html`, en une seule écriture
après validation. En cas d’échec, la page précédente reste disponible. Le HTML embarque styles,
données et JavaScript. Le navigateur n’a besoin d’aucune clé pour consulter le catalogue.

Pour tester avec un dépôt local contenant les index et des versions finales ou RC, lancer depuis
la racine du projet, puis ouvrir `build/catalog/index.html` dans un navigateur.

```bash
mkdir -p build/catalog
(cd build/catalog && python3 -B ../../scripts/release/maven_catalog.py --local ../staging)
```

## Vérifier l'accès anonyme après publication

Remplacer `VERSION` par une version publiée sur R2, sans le `v` du tag.

```bash
base=https://maven.getlegio.dev/io/fginc/legio/legio-nuntius
curl -fsS "$base/maven-metadata.xml"
curl -fsSI "$base/$VERSION/legio-nuntius-$VERSION.jar"
```

Dans un projet Gradle, définir `legioVersion` dans `gradle.properties`, puis utiliser
ce bloc dans `build.gradle.kts`. Maven Central fournit les bibliothèques tierces.

```kotlin
repositories {
    mavenCentral()
    exclusiveContent {
        forRepository { maven { url = uri("https://maven.getlegio.dev") } }
        filter { includeGroup("io.fginc.legio") }
    }
}
val legioVersion: String by project
dependencies { implementation("io.fginc.legio:legio-nuntius:$legioVersion") }
```

Avec Maven, ajouter au POM du projet le dépôt suivant. Maven Central reste disponible par défaut.

```xml
<repositories>
  <repository>
    <id>legio-community</id>
    <url>https://maven.getlegio.dev</url>
    <snapshots><enabled>false</enabled></snapshots>
  </repository>
</repositories>
```

Vérifier avec `./gradlew dependencies --configuration runtimeClasspath` ou `mvn dependency:tree`
que la seule dépendance directe `io.fginc.legio:legio-nuntius` apporte aussi
`legio-operations-api` et `legio-api` dans la même version.
