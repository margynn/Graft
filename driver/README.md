# Driver

Performance driver:

```md
Oui. Le design est correct, mais le débit reste limité à environ un fsync par entrée. Voici ce qui pèse, du plus important au moins important :

1.  Une écriture disque par Step, sans regroupement

- Chaque Propose, Receive ou Tick qui produit un Persist fait son propre Put, avec un segment à chaque fois. Le débit est donc borné par la latence de
  Put, par exemple environ 1 000 propositions/s pour 1 ms.
- Solution : vider inbox et les propositions en attente avant de faire un seul Step, puis un seul Put pour tout le lot. Ça demande un Propose
  multi-entrées dans le cœur, ou un Step sur plusieurs inputs.

2.  Le leader écrit sur disque avant d'envoyer

- La boucle attend la fin du Persist avant de faire les Send, donc la latence de commit vaut le fsync du leader, plus le réseau, plus le fsync du
  follower.
- Raft (§10.2.1) permet au leader d'envoyer en parallèle de son propre fsync : il ne doit simplement pas se compter dans le quorum avant que l'écriture
  soit durable.
- Ce qu'on paie : le cœur doit suivre l'index déjà durable, plus de complexité.

3.  Chaque proposition déclenche un heartbeat vers tous les pairs

- onPropose appelle n.heartbeat(), ce qui fait un AppendEntries par pair et par proposition. Avec N propositions et P pairs, on envoie N×P messages,
  chacun encodé séparément.
- C'est corrigé par le regroupement du point 1 : un seul envoi par lot.

4.  Les mailboxes petites et qui jettent les messages

- mailboxSize = 4 et on jette le message le plus récent. Sous charge, des AppendEntries sont perdus, et la réplication attend le prochain tick (100 ms)
  pour les renvoyer. La latence monte d'un coup au lieu de se dégrader doucement.
- Solution : garder seulement le dernier AppendEntries par pair (il remplace les précédents au lieu d'être jeté), ou augmenter la taille. Pour tous les
  autres types de message, jeter reste acceptable.

5.  Un seul envoi à la fois par pair

- Le sender de chaque pair attend chaque Send, qui peut durer jusqu'au timeout. Le débit par pair est donc borné par 1 / RTT, sans pipelining. C'est
  acceptable une fois les envois regroupés.

6.  Le côté follower

- Chaque AppendEntries reçu donne un Put avant la réponse. C'est le même problème qu'au point 1 et ça se règle de la même façon, en vidant l'inbox
  avant de faire un Step.

Ce qui est déjà bon

- L'applier tourne à part : une machine à états lente ne retarde pas les ticks.
- Les envois sont non bloquants, donc un pair lent ne ralentit pas la boucle.
- La pression sur l'inbox remonte proprement au transport.

Priorité : 1, puis 4. Le regroupement corrige aussi 3 et 6. Le point 2 ne vaut le coup qu'en cherchant la latence minimale.
```
