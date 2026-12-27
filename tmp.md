1.  Nouveau learner qui démarre vide (onReceive + InstallSnapshot)
    - Problem: onReceive filtre if !n.members.contains(env.From) → un learner vierge droppe le 1er AppendEntries/InstallSnapshot du leader; et un InstallSnapshot compacté ne contient pas les
      EntryConfig du log.
    - Solution: Soit démarrer le learner avec les voters initiaux, soit accepter AppendEntries/InstallSnapshot quand n.members.len() == 0; et inclure Config dans InstallSnapshot pour mettre à jour
      n.members dans onRestored.

2.  Isolation des learners vis-à-vis des élections
    - Problem: Un learner ne doit jamais lancer d'élection ni voter.
    - Solution:
      - onTick: ne pas appeler preCampaign() si n.members.learners.contains(n.id) (ou si n.id n'est pas voter).
      - election.go: envoyer PreVote/RequestVote uniquement à n.members.voters, et ne compter que les votes de voters.

3.  Quorum / checkQuorum / advanceCommit
    - Problem: Un learner qui répond à un heartbeat ne doit pas compter dans recentActive ni dans advanceCommit.
    - Solution: Dans onAppendEntriesResponse, n'ajouter à l.recentActive que si n.members.voters.contains(from); dans quorum() et advanceCommit(), n'itérer que sur n.members.voters.

4.  Validation + Persistance (driver/codec)
    - Réactiver validateConfig dans NewNode (core/node.go:84).
    - Encoder/décoder EntryConfig et Persist.Config dans driver/codec + driver/journal.go.
