## Objet

<!-- Quel problème résout la PR ? Lier l’issue si elle existe. -->

## Conception

<!-- Expliquer le choix et ses effets sur les utilisateurs. -->

### Modularité

<!-- Si la PR touche legio-core ou legio-api (tests, build et docs compris) ou crée un module,
remplir chaque ligne. Sinon, supprimer cette section. Pour une nouvelle SPI et son implémentation,
remplacer la colonne Réponse par deux colonnes, une pour chacune. -->

[Grille de revue (§6)](https://github.com/fg1nc/legio/blob/main/docs/guidelines/modularity.fr.md)

| Question | Réponse |
|---|---|
| 1. Indispensable au contrat minimal ? Quelle garantie ? | |
| 2. Réalisable dans un module via l’API ou une SPI ? | |
| 3. Un critère d’extraction du §4 s’applique-t-il ? Lequel ? | |
| 4. Cœur lisible et testable sans les modules facultatifs ? Quel test ? | |
| 5. ArchUnit passe-t-il sans assouplissement ? Commande et résultat ? | |

**Emplacement retenu** <!-- Cœur ou module nommé, avec justification. -->

## Vérification

<!-- Commandes exécutées et résultats. -->

## Limites

<!-- Signaler les cas non vérifiés ou supprimer cette section. -->
