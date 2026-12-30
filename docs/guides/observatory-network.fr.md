[Guide de Legio](../README.fr.md) · [English](observatory-network.md)

<!-- À garder synchronisé avec observatory-network.md. -->

# Examiner une liaison TCP

Dans **Membres → Liaisons**, choisir deux membres actifs sous le schéma puis cliquer
sur **Observer la liaison**. Une console lite peut ainsi examiner les échanges
entre deux serveurs. Le test manuel **Tester les liaisons** reste indépendant.
Il envoie des pings depuis le membre local et affiche leurs résultats pendant
une minute.

Le premier relevé donne les volumes depuis l'ouverture des connexions TCP.
Les suivants donnent aussi le débit et le délai aller-retour moyen des
échanges terminés entre deux relevés, traitement distant compris. La ligne
A → B décrit les requêtes initiées par A et les réponses correspondantes de B.
La carte de A cumule les requêtes émises par A et les réponses de A aux
requêtes de B. Les cartes des membres distants sont visibles sur leur page
de la topologie. Les compteurs incluent les messages internes au cluster,
dont la collecte lorsqu'elle passe par la liaison. Ils excluent l'encapsulation
TCP et TLS, les délais de connexion et les requêtes sans réponse.

Un tiret indique une mesure absente. Sans nouvel échange, le débit vaut zéro
et la latence reste inconnue. Une reconnexion ou une interruption de plus
de huit secondes impose un nouveau relevé de référence. **Suspendre** fige
le dernier relevé horodaté. Après un changement de membre ou de génération,
relancer explicitement l'observation.

Chaque relevé de `GET /api/observatory/link?from=A&fg=1&to=B&tg=2` utilise
les identifiants et générations des deux membres. Le service vérifie son
registre et demande les compteurs existants aux deux sources en parallèle,
sans leur demander de se contacter. Une source indisponible donne `null`
pour son sens de communication. La page observe une paire à la fois, au
plus une fois toutes les deux secondes, et arrête la collecte en quittant
la vue. Chaque service accepte quatre relevés par seconde au maximum.
