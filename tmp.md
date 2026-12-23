### 2. La compaction ne se fait qu'une seule fois

- Problème :
  - L'applier envoie maintenant Compact sur out (driver.go:137), et plus sur snapshotc.
  - Personne n'écrit donc dans compaction.ready : le case de loop.go:64-69 ne se déclenche jamais.
  - running reste à true après le premier snapshot, et plus aucun ne repart.
- Correction : remettre running à false quand un Compact passe dans collect, et supprimer ready et snapshotc.
  - loop.go, dans collect, avant l.node.Step(in) :

```go
        if _, ok := in.(*core.Compact); ok {
           l.compaction.running = false // the snapshot in flight is done
        }
```

- loop.go:35-40 : retirer ready de compaction.
- loop.go:64-69 : supprimer le case idx := <-l.compaction.ready.
- driver.go:89 et 118 : supprimer snapshotc.

### 3. Risque de deadlock : out est branché sur reqc (driver.go:137)

- Problème :
  - reqc est la file des messages réseau (inboxSize = 512), partagée avec Deliver.
  - Si elle est pleine, l'applier se bloque en écrivant dans out, pendant que loop est bloqué en écrivant dans applyc. Les deux s'attendent.
  - Le commentaire applier.go:19 (« never blocks (capacity 2) ») est faux avec ce câblage.
- Correction : un canal dédié de capacité 2, au plus un snapshot et un restore en cours.
  - driver.go:89 :

```go
     applierc := make(chan core.Input, 2) // applier -> loop: one Compact + one Restored in flight
```

- Dans le littéral de loop : applierc: applierc,. Dans celui de l'applier : out: applierc,.
- loop.go, dans la struct : applierc <-chan core.Input // Compact, Restored from the applier.
- loop.go, dans le select bloquant de run, à la place de l'ancien case sur ready :

```go
        case in = <-l.applierc:
```

### 4. Taille de restorec incohérente

- Problème : driver.go:90 crée le canal avec inboxSize (512), alors que loop.go:120 dit « capacity 1 ».
- Correction : restorec := make(chan core.Restore, 1). Le cœur garantit un seul restore à la fois, donc l'envoi ne bloque jamais.

### Résultat

- Trois canaux, chacun dans un seul sens :
  - applyc : loop → applier, commits ;
  - restorec : loop → applier, restores ;
  - applierc : applier → loop, Compact et Restored.
- Côté loop : plus aucun cas particulier pour la compaction dans run.
- Côté compaction : running passe à true dans onCommit et repasse à false dans collect.
