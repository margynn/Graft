2. de promouvoir automatiquement un learner une fois qu'il a rattraper le gap.

3)  Quorum / checkQuorum / advanceCommit
    - Problem: Un learner qui répond à un heartbeat ne doit pas compter dans recentActive ni dans advanceCommit.
    - Solution: Dans onAppendEntriesResponse, n'ajouter à l.recentActive que si n.members.voters.contains(from); dans quorum() et advanceCommit(), n'itérer que sur n.members.voters.

4)  Validation + Persistance (driver/codec)
    - Réactiver validateConfig dans NewNode (core/node.go:84).
    - Encoder/décoder EntryConfig et Persist.Config dans driver/codec + driver/journal.go.
