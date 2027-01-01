<!-- À garder synchronisé avec osv.md. -->

# Vérifier les dépendances Maven avec OSV

[English](osv.md)

Depuis la racine du dépôt, avec JDK 25, Bash, `curl`, `jq` et
[OSV-Scanner 2.8.1](https://github.com/google/osv-scanner/releases/tag/v2.8.1),
exécuter le bloc suivant. La première étape peut télécharger des dépendances Gradle.
La seconde télécharge [la base Maven publique](https://google.github.io/osv.dev/data/#per-ecosystem-downloads).
La comparaison est locale. Aucun inventaire n’est envoyé à OSV.

```bash
(
  set -euo pipefail
  ./gradlew --max-workers=2 -I scripts/ci/osv.gradle osvInventory
  export OSV_SCANNER_LOCAL_DB_CACHE_DIRECTORY="$PWD/build/osv/cache"
  archive="$OSV_SCANNER_LOCAL_DB_CACHE_DIRECTORY/osv-scalibr/Maven/all.zip"
  mkdir -p "$(dirname "$archive")"
  curl -fsSL --retry 2 -D build/osv/headers -o "$archive" \
    https://storage.googleapis.com/osv-vulnerabilities/Maven/all.zip
  shasum -a 256 "$archive" build/osv/gradle.lockfile

  status=0
  osv-scanner scan source --offline --offline-vulnerabilities --all-packages --all-vulns \
    --lockfile build/osv/gradle.lockfile --format json > build/osv/result.json || status=$?
  if (( status > 1 )); then exit "$status"; fi
  export LC_ALL=C
  cut -d= -f1 build/osv/gradle.lockfile | sort > build/osv/expected
  jq -r '.results[].packages[].package | .name + ":" + .version' build/osv/result.json \
    | sort > build/osv/scanned
  diff -u build/osv/expected build/osv/scanned
  jq -r '.results[].packages[] | .package as $p | .vulnerabilities[]? |
    [$p.name, $p.version, .id] | @tsv' build/osv/result.json
  exit "$status"
)
```

Le contrôle exige la réussite du téléchargement, le chargement de la base Maven
et l’égalité exacte des coordonnées attendues et lues. Une erreur ou une différence
invalide le relevé. Après ces vérifications, un code scanner de 0 indique qu’aucun
avis ne correspond, 1 affiche les avis à examiner. Chaque ligne du fichier
`build/osv/gradle.lockfile` associe une version aux modules et configurations qui
l’utilisent. Ce fichier sert uniquement au scanner. Il ne verrouille aucune version
du build.

## Limites

La base évolue. Un nouveau relevé peut donner d’autres résultats. Le contrôle
porte sur les artefacts Maven externes résolus, dépendances transitives comprises.
Il exclut les plugins Gradle, processeurs d’annotations, plateformes sans artefact,
images, outils natifs et le contenu interne des JAR. Il ne garantit pas l’absence
de vulnérabilité.
