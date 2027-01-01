<!-- Keep in sync with maven-r2.fr.md. -->

# Public Maven repository of Legio Community on Cloudflare R2

[Français](maven-r2.fr.md)

The `maven-r2` job of the [Release workflow](../../.github/workflows/release.yml) complements GitHub Packages.
It stays off as long as the repository variable `R2_MAVEN_BUCKET` is absent.
It publishes the **next** final and candidate versions after the GitHub release is created.
Snapshots, PR builds and rebuilds of the CLI alone never write to it.
Versions already released are not copied automatically.

## Prepare Cloudflare

1. Turn on R2 and create a **Standard** bucket dedicated to Community, for example `legio-community-maven`,
   in the default jurisdiction (global S3 endpoint). Keep the objects of the old
   versions, with no expiration rule. Every file in this bucket will be public.
2. In **R2 → Manage API Tokens**, create an **Object Read & Write** token limited to this bucket alone.
   Keep the **Access Key ID** and the **Secret Access Key** shown at creation. The token used
   to deploy the Pages site is not enough. Also note the Cloudflare account ID.
3. In the bucket settings, connect the custom domain `maven.getlegio.dev` and wait
   for HTTPS to become active. Keep `r2.dev` off. Public read access must require neither a login
   nor an interactive challenge for GET and HEAD requests.
4. If the Cloudflare cache is on, exclude `/`, `/index.html`, the paths that contain `/maven-metadata.xml`
   (checksums included) and the 404 responses. Versioned files can stay in the cache for one year.

The [R2 domain](https://developers.cloudflare.com/r2/buckets/public-buckets/) requires a zone in the
same Cloudflare account. If Gandi hosts the DNS, the external CNAME used for the Pages documentation
is not enough. For a full zone, reproduce and check the records (including MX and TXT),
prepare the DNSSEC transition if necessary, then change the name servers at Gandi. The domain
can stay registered at Gandi. The [partial zone](https://developers.cloudflare.com/dns/zone-setups/partial-setup/)
lets you keep the external DNS with a Business or Enterprise plan.

## Show the catalog at the root

R2 serves [index.html](https://maven.getlegio.dev/index.html) directly. To open
[maven.getlegio.dev](https://maven.getlegio.dev/) too without giving the file name, create, only once,
a [URL rewrite rule](https://developers.cloudflare.com/rules/transform/url-rewrite/create-dashboard/)
in the `getlegio.dev` zone, under **Rules → Overview → Create rule → URL Rewrite Rules**.

1. Choose **Custom filter expression**, then enter
   `(http.host eq "maven.getlegio.dev" and http.request.uri.path eq "/")`.
2. For **Path**, choose **Rewrite to → Static** and enter `/index.html`.
   Keep the query string and deploy the rule.
3. After the first publication, check that `/` and `/index.html` return the same HTML.
   The URL of an artifact that does not exist must still return **404**. A general fallback
   rule would make Maven and Gradle interpret HTML.

## Turn on GitHub Actions

In `fg1nc/legio`, open **Settings → Environments → release** for the secrets.
You can reuse a repository secret that the job can already read, such as `CLOUDFLARE_ACCOUNT_ID`.

| Location | Name | Value |
| --- | --- | --- |
| Secret | `CLOUDFLARE_ACCOUNT_ID` | Account ID, 32 hexadecimal characters |
| Secret | `R2_ACCESS_KEY_ID` | S3 key ID |
| Secret | `R2_SECRET_ACCESS_KEY` | S3 secret key |
| **Repository** variable | `R2_MAVEN_BUCKET` | Exact name of the bucket, without URL or prefix |

Add the variable last, in **Settings → Secrets and variables → Actions → Variables**.
GitHub evaluates the condition of the job before it loads the environment. To suspend the next
R2 publications, remove this variable. Artifacts already published stay available.

## Publication and resumption

The `publish` job uses the same Gradle call for GitHub Packages and the local repository. The
Actions artifact `maven-repository` keeps the latter for seven days. The R2 job checks the inventory of the
publishable modules and the files before the upload. It creates the versioned files only if they are absent.
An identical file allows the job to resume. Different content at the same path stops the job.

Publications are serialized. After all the modules are uploaded, each `maven-metadata.xml`
is merged with the remote versions, under an ETag condition. The numbers are sorted numerically.
`latest` includes the RCs, `release` names the last final version and stays absent as long as there is none.
Use an exact version to guarantee the choice of the client. A new run also repairs the
MD5, SHA-1, SHA-256 and SHA-512 checksums. There is no global transaction between the objects of the bucket.

On failure, fix the configuration, then rerun **only the maven-r2 job** in the same
run before the artifact expires. Do not recreate the tag and do not overwrite a file in conflict.
If the artifact has expired, find the original bytes and examine the partial publication before any
action. The compilation can include a different timestamp.

## Catalog update

The [Maven catalogue](../../.github/workflows/maven-catalog.yml) workflow runs after the success
of `maven-r2`, RCs included. The initial merge and the changes to the catalog on
`main` also regenerate the page with the existing versions. To rebuild it alone, use
**Actions → Maven catalogue → Run workflow** on `main`. The R2 credentials above are enough.

The generator lists the modules under `io/fginc/legio/` with `ListObjectsV2`, reads the versions in
each `maven-metadata.xml`, then reads the Gradle `.module` descriptors. The date shown is the one
when the descriptor was put in R2. The version selected by default is the last final version of the
module or, failing that, the last RC. Runtime dependencies are expanded for the Legio modules
only. New modules appear in **Autres modules** (Other modules) until they get their
description in [modules.json](../../scripts/release/catalog/modules.json).

The generation shares the R2 publication queue and replaces only `index.html`, in a single write
after validation. On failure, the previous page stays available. The HTML embeds the styles,
the data and the JavaScript. The browser needs no key to read the catalog.

To test with a local repository that contains the indexes and final or RC versions, run this from
the project root, then open `build/catalog/index.html` in a browser.

```bash
mkdir -p build/catalog
(cd build/catalog && python3 -B ../../scripts/release/maven_catalog.py --local ../staging)
```

## Check anonymous access after publication

Replace `VERSION` with a version published on R2, without the `v` of the tag.

```bash
base=https://maven.getlegio.dev/io/fginc/legio/legio-nuntius
curl -fsS "$base/maven-metadata.xml"
curl -fsSI "$base/$VERSION/legio-nuntius-$VERSION.jar"
```

In a Gradle project, define `legioVersion` in `gradle.properties`, then use
this block in `build.gradle.kts`. Maven Central provides the third-party libraries.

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

With Maven, add the following repository to the project POM. Maven Central stays available by default.

```xml
<repositories>
  <repository>
    <id>legio-community</id>
    <url>https://maven.getlegio.dev</url>
    <snapshots><enabled>false</enabled></snapshots>
  </repository>
</repositories>
```

Check with `./gradlew dependencies --configuration runtimeClasspath` or `mvn dependency:tree`
that the single direct dependency `io.fginc.legio:legio-nuntius` also brings
`legio-operations-api` and `legio-api` in the same version.
