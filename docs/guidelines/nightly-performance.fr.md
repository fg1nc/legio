<!-- À tenir à jour avec nightly-performance.md. -->

# Détecter un ralentissement chaque nuit

[English](nightly-performance.md)

Une commande dit si la branche `main` est devenue plus lente que la dernière version publiée. Elle mesure
les deux dans le même passage, à tour de rôle, sur la machine où vous la lancez. Elle ne garde aucun
chiffre de référence : ce qui ralentit la machine cette nuit-là ralentit les deux versions.

Aucun workflow ne la lance. Les machines de GitHub Actions sont partagées et trop irrégulières, et une
machine à nous ne doit pas être rattachée à un dépôt public. Lancez-la depuis le planificateur d’une
machine calme.

## Lancer la commande

Avec git, Python 3.9 ou plus récent, un JDK 25 et 8 Go de mémoire libre, sur macOS ou Linux :

```sh
python3 scripts/performance/nightly.py          # the last v* tag and origin/main: about 30 minutes, 85 at most
python3 scripts/performance/nightly.py --quick  # shows that everything works, in 10 minutes; figures mean nothing
```

| Option | Effet | Défaut |
|---|---|---|
| `--results` | Dossier qui reçoit un dossier daté par passage, hors du dépôt | `~/.local/state/legio-performance` |
| `--base` | Révision à laquelle comparer | la dernière étiquette `v*` avant la candidate, versions candidates comprises |
| `--candidate` | Révision à juger | `origin/main`, récupérée d’abord |
| `--cases` | Une partie des cas, séparés par des virgules | tous |
| `--rounds` | Tours de chaque côté | 6 |
| `--least` | Tours calmes de chaque côté nécessaires pour décider | 5 |
| `--tolerance` | Plus petit écart qui compte, en pour cent | 10 |
| `--quiet` | Processeurs que les autres programmes peuvent prendre | 2 |
| `--wait` | Attente maximale du calme avant un tour, en minutes | 15 |
| `--limit` | Limite de toute la commande, en minutes | 85 |
| `--force` | Mesurer même quand les deux révisions l’ont déjà été | |

La commande construit les deux révisions depuis leurs sources dans un dossier temporaire de `--results`,
qu’elle supprime. Elle ne modifie jamais votre copie de travail. Définissez `GRADLE_USER_HOME` pour lui
donner des caches à elle.

## Lire le résultat

| Code de sortie | Sens |
|---|---|
| 0 | Pas de régression. Aussi quand `main` n’a pas bougé depuis la dernière décision |
| 10 | Au moins un cas est plus lent |
| 20 | Pas mesuré, ou pas assez bien pour conclure : machine occupée, limite de temps, construction en échec, autre passage en cours |
| autre | La commande elle-même a échoué |

`summary.md`, dans le dossier daté, donne le temps médian, le plus bas et le plus haut de chaque cas de
chaque côté. Les résultats de JMH et les journaux sont à côté. Rien ne quitte la machine.

| Décision | Condition |
|---|---|
| slower (plus lent), faster (plus rapide) | Chaque tour d’un côté est au-delà de chaque tour de l’autre, et les médianes diffèrent de plus que la tolérance |
| no difference (pas d’écart) | Les médianes diffèrent de moins que la tolérance |
| no decision (pas de décision) | Les médianes diffèrent de plus, mais les tours se chevauchent ; ou trop peu de tours calmes |
| not compared (pas comparé) | La version publiée n’a pas ce cas |

Avec six tours de chaque côté, le hasard seul donne un faux « slower » dans un cas sur 924 au plus quand
les deux versions sont identiques et les tours indépendants : avec cinq cas, environ une nuit sur 185. La
tolérance le rend plus rare. Une perturbation qui dure le rend plus fréquent : avant de chercher la cause
d’une régression, confirmez-la avec `--force`.

## Ce qui est mesuré

Trois membres dans une JVM, sur la boucle locale. La map a 400 000 entrées de 100 octets, une copie de
secours, et plus de 10 000 entrées par partition.

| Cas | Temps mesuré |
|---|---|
| `get`, `set` | Une lecture ou une écriture, un seul appelant |
| `scan` | La lecture de toute la map, page par page |
| `compareCopies` | Un tour de comparaison des copies sur les trois membres, après 1 000 écritures |
| `purge` | De l’expiration de toutes les entrées jusqu’à ce que les membres n’en gardent aucune |

- Un ralentissement sous la tolérance ne se voit pas, ni celui qui ne fait que
  reprendre un gain obtenu depuis la dernière version.
- `purge` suit le rythme de la tâche de fond plus que son coût en processeur.
- Les cas ne disent rien d’un vrai réseau, de la persistance sur disque ou de nombreux appelants à la fois.

## Ajouter un cas

Ajoutez une méthode à [Nightly.java](../../legio-bench/src/jmh/java/io/fginc/legio/bench/Nightly.java), et
son nom à `CASES` dans [nightly.py](../../scripts/performance/nightly.py). Ce fichier, pris dans la copie de
travail qui contient la commande, est compilé avec les deux révisions : n’utilisez que l’API publique que
les deux possèdent. Passez par la réflexion pour le reste, pendant la préparation du cas. Il échoue alors
seul sur la révision qui ne l’a pas, et les autres cas sont quand même comparés. Quand le fichier ne
compile pas d’un côté, la commande le dit et sort avec 20.

## La planifier

Utilisez un clone qui ne sert qu’à cela, pour que la commande suive `main`. Avec cron :

```text
30 3 * * * cd /path/to/legio && git pull -q --ff-only && python3 scripts/performance/nightly.py >> /path/to/nightly.log 2>&1
```

Sur macOS, avec launchd : `ProcessType` évite les processeurs réservés aux tâches de fond.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>org.example.legio-performance</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/sh</string>
    <string>-c</string>
    <string>git pull -q --ff-only &amp;&amp; exec python3 scripts/performance/nightly.py</string>
  </array>
  <key>WorkingDirectory</key><string>/path/to/legio</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>JAVA_HOME</key><string>/path/to/jdk-25</string>
  </dict>
  <key>StartCalendarInterval</key>
  <dict><key>Hour</key><integer>3</integer><key>Minute</key><integer>30</integer></dict>
  <key>ProcessType</key><string>Interactive</string>
  <key>StandardOutPath</key><string>/path/to/nightly.log</string>
  <key>StandardErrorPath</key><string>/path/to/nightly.log</string>
</dict>
</plist>
```
