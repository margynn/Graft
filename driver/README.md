# Driver

1.  Regrouper les Step (le plus gros gain)
    - Problème : loop.run traite un seul input par itération. Chaque Propose ou Receive qui persiste produit donc son propre Put via journal.write. Le débit est borné par environ 1/latence de Put.
    - Solution : après le premier select, vider de façon non bloquante inbox et proposec. Ensuite, soit un Node.Step(inputs...), soit un Propose multi-entrées, et un seul journal.write pour tout le lot.
    - Bonus : ça corrige aussi le point 3 (heartbeat par proposition, propose.go:40) et le point 6 (un Put par AppendEntries côté follower).
    - Tradeoff : il faut changer l'API du cœur, Step n'accepte aujourd'hui qu'un input.
