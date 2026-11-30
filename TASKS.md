Justesse (bloquant)

- Le log n'est pas persisté. PersistState ne contient que le terme et le vote.
  - Solution → Ajouter une sortie PersistEntries{Entries}, ou Truncate+Append, émise avant les Send. Ça vaut pour le leader dans onPropose comme pour le follower dans
    appendEntries : la troncature d'un suffixe en conflit doit aussi être persistée.
  - Tradeoff → Contrat plus lourd pour le driver, mais c'est le seul moyen de survivre à un crash.
- Rien n'est appliqué. lastApplied n'est jamais utilisé et aucune sortie ne livre les entrées commitées.
  - Solution → Ajouter une sortie Apply{Entries} pour (lastApplied, commitIndex], avec avancement de lastApplied.
  - Tradeoff → Il faut choisir si Apply peut partir avant la persistance : oui côté leader, c'est l'optimisation §10.2.1 de la thèse.
- Pas d'entrée no-op au début du mandat (§5.4.2, thèse §6.4).
  - Solution → becomeLeader ajoute une entrée vide au terme courant. Sans elle, les entrées des termes précédents ne sont commitées qu'à l'arrivée d'une nouvelle proposition.
    C'est aussi un prérequis pour les lectures linéarisables.
  - Tradeoff → Une entrée de plus par élection.
- Pas de reprise après redémarrage.
  - Solution → Un constructeur Restore(id, peers, hardState, entries). Aujourd'hui, newNodeState repart toujours de zéro.
- Pas de garde-fou contre la troncature d'entrées commitées.
  - Solution → appendEntries panique si un conflit tombe à un index <= commitIndex.
  - Tradeoff → Coûte une comparaison, et détecte les bugs tôt.

Performance et robustesse

- Pas de limite de taille par message. sendAppendEntries envoie tout le suffixe à partir de nextIndex.
  - Solution → Plafonner avec MaxEntriesPerMsg ou MaxBytesPerMsg.
- Le même suffixe est renvoyé à chaque tick. nextIndex n'avance qu'à l'ack, donc chaque heartbeat retransmet toutes les entrées non confirmées.
  - Solution → Avancer nextIndex de façon optimiste à l'envoi, avec un mode probe/replicate et une fenêtre d'envois en vol, comme le Progress d'etcd.
  - Tradeoff → Plus d'état côté leader.
- Le backoff recule d'un index par aller-retour.
  - Solution → Ajouter un indice de conflit (ConflictIndex, ConflictTerm) à AppendEntriesResponse (§5.3, fin de section).
  - Tradeoff → Ajoute des champs au wire.
