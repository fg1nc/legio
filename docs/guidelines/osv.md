<!-- Keep in sync with osv.fr.md. -->

# Check the Maven dependencies with OSV

[Français](osv.fr.md)

From the repository root, with JDK 25, Bash, `curl`, `jq` and
[OSV-Scanner 2.8.1](https://github.com/google/osv-scanner/releases/tag/v2.8.1),
run the following block. The first step can download Gradle dependencies.
The second downloads [the public Maven database](https://google.github.io/osv.dev/data/#per-ecosystem-downloads).
The comparison is local. No inventory is sent to OSV.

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

The check requires a successful download, a loaded Maven database
and an exact match between the expected coordinates and those read. An error or a difference
invalidates the record. After these checks, a scanner code of 0 means that no
advisory matches, and 1 shows the advisories to examine. Each line of the file
`build/osv/gradle.lockfile` associates a version with the modules and configurations that
use it. This file is only for the scanner. It locks no version
of the build.

## Limits

The database changes. A new record can give other results. The check
covers the resolved external Maven artifacts, transitive dependencies included.
It excludes the Gradle plugins, annotation processors, platforms without an artifact,
images, native tools and the internal content of the JARs. It does not guarantee the absence
of vulnerabilities.
