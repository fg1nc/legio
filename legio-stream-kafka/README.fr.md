<!-- À garder synchronisé avec README.md. -->

# legio-stream-kafka

[English](README.md)

Le connecteur Kafka (module JPMS `io.fginc.legio.stream.kafka`) apporte le cœur,
slf4j et `kafka-clients` avec ses bibliothèques de compression zstd, lz4 et
snappy. Ajoutez [`legio-stream`](../legio-stream/README.fr.md) sur les membres
qui exécutent le flux et activez `service(Streams.SERVICE)`. Le connecteur
y annonce alors `stream.kafka@1`.

Pour soumettre à distance, installez le connecteur et
[`legio-stream-client`](../legio-stream-client/README.fr.md) sur le demandeur.
Le coordinateur liste les partitions Kafka. Chaque exécutant doit réunir
[toutes les capacités du plan](../legio-stream/README.fr.md#placer-les-opérateurs).

```java
Streams.on(legio)
        .from(KafkaStreamSource.<String, String>of("broker:9092", "orders").group("legio-orders"),
                WatermarkStrategy.none())
        .map(KafkaRecord::value)
        .to(KafkaStreamSink.<String>of("broker:9092", "orders-clean"))
        .start("orders-clean");
```

- **Source.** Chaque partition des topics est une split, lue par une sous-tâche avec son propre
  consommateur assigné à la partition (pas de rééquilibrage de groupe). La position est l'offset du
  prochain enregistrement : un stream redémarré reprend aux offsets de son dernier checkpoint, sans
  perte ni doublon. Chaque `KafkaRecord` (topic, partition, offset, horodatage, clé, valeur) est émis
  avec son horodatage Kafka comme temps d'événement. Une partition jamais lue part de l'offset
  engagé par le groupe (`group(...)`), sinon du plus ancien enregistrement (`fromLatest()` : de la
  fin). Avec un groupe, chaque checkpoint complet engage ses offsets dans le groupe (suivi du retard).
  Clés et valeurs en `String` par défaut ; tout réglage du consommateur passe par `property(...)`.
- **Destination.** Producteur idempotent, `acks=all` : chaque élément est envoyé à l'écriture,
  `prepare` attend l'accusé de Kafka et échoue si un envoi a échoué. Valeur `String.valueOf(élément)`,
  clé nulle, sauf `keyedBy(...)` et `values(...)`.
- **Garantie de la destination : au moins une fois.** kafka-clients 4.4 ne permet pas à un nouveau
  producteur de terminer une transaction préparée avant un arrêt (l'API à deux phases de KIP-939,
  `initTransactions(keepPreparedTxn)`, `prepareTransaction()`, `completeTransaction(...)`, n'est pas
  publique) : un checkpoint ne pourrait pas être validé après un redémarrage. Après une reprise, les
  enregistrements écrits depuis le dernier checkpoint sont renvoyés.
- **Tests.** Un broker KRaft embarqué (`kafka-test-common-runtime`, en `testImplementation`) ; ils
  passent aussi sous Windows (les fichiers du broker restent dans `build/kafka`, verrouillés un moment
  après l'arrêt).
