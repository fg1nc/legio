[Guide de Legio](../README.fr.md) / Données · [English](data.md)

<!-- À garder synchronisé avec data.md. -->

# Choisir le niveau de cohérence d’une map

Une clé détermine sa partition. Par défaut, Legio répartit 271 partitions et cherche à placer une copie de secours de chaque partition sur un autre membre. `LEGIO_BACKUP_COUNT` règle le nombre de secours. Les membres de données doivent partager ce réglage.

Le choix se fait **par opération sur une clé**. Dans cet extrait, `legio` est une instance démarrée et `LegioMap` provient de `io.fginc.legio` et `Consistency` de `io.fginc.legio.api`.

```java
LegioMap<String, String> commandes = legio.memberMap("commandes");
var majorite = commandes.withConsistency(Consistency.QUORUM);
majorite.set("A", "payée");
String etat = majorite.get("A");
```

La vue `majorite` conserve le niveau demandé. La variable `commandes` garde ses réglages d’origine. Un parcours de la map ou un `clear` ne devient pas une transaction en utilisant cette vue.

## Combien de membres doivent répondre ?

| Choix | Avec un secours | Avec deux secours | Conséquence |
| --- | --- | --- | --- |
| Par défaut | Le primaire tolère un échec de réplication | Idem | Une lecture peut rendre une valeur ancienne en cas de coupure |
| `ONE` | 1 | 1 | Le primaire réplique en arrière-plan |
| `QUORUM` | 2 | 2 | La majorité stricte des copies configurées doit répondre |
| `ALL` | 2 | 3 | L’absence d’une seule copie peut bloquer l’opération |
| `AVAILABLE` | Jusqu’à 2 | Jusqu’à 3 | Toutes les copies possibles dans la vue actuelle doivent répondre |

Avec deux membres et un secours, perdre un membre empêche d’atteindre `QUORUM`. Avec trois membres et deux secours, deux réponses suffisent encore pour ce niveau. Ces seuils comptent le primaire. La redondance `SAFE` indique le placement des copies. Elle ne garantit aucune transaction globale entre clés.

```bash
./gradlew demo -Pdemo=consistency
./gradlew demo -Pdemo=redundancy
```

La première démo compare `QUORUM` et `ALL` pendant une indisponibilité. La seconde montre la reconstruction des copies après la perte d’un membre.

## Que faire si le résultat d’une écriture est inconnu ?

Un délai dépassé peut survenir **après** l’application de l’écriture. Si vous recevez `UnknownOutcomeException`, conservez l’identifiant de l’opération et vérifiez l’état métier avant de décider de réessayer. Par exemple, après un débit, recherchez son identifiant dans le journal des débits. Le seul solde courant ne permet pas de déduire si cette opération précise a réussi. Concevez les effets externes pour qu’un doublon reste sans conséquence.

[Référence des niveaux](../reference/maps.fr.md#cohérence-par-opération) · [Suite — calcul en Java](compute.fr.md)
