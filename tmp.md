### 3. Le restore n'est jamais déclenché (bloquant : la state machine diverge)

- Problème :
  - restorec (driver.go:123) n'est jamais alimenté.
  - Après un InstallSnapshot, le cœur émet un Commit qui ne contient que les entrées après le snapshot (core/step.go:56). L'applier les applique sur un état incomplet.
  - select entre restorec et applyc ne garantit aucun ordre (applier.go:41 / 55).
- Correction :
  - a. Le cœur signale l'install, ce qui évite de la deviner dans le driver.
    - core/io.go:76-79 :

```go
  type Commit struct {
     Index    Index
     Entries  []Entry
     Snapshot Index // >0: a snapshot was installed up to here; restore it before Entries
  }
```

```
  - `core/step.go:55-61` :

```

```go
     if postCommitted > preCommitted {
        lo := max(preCommitted, n.persistent.log.snapshotIndex) // installed: applied by Restore
        c := &Commit{
           Index:   postCommitted,
           Entries: n.persistent.log.between(lo, postCommitted),
        }
        if postSnapshot > preCommitted { // installed, not compacted: Compact never passes commit
           c.Snapshot = postSnapshot
        }
        out = append(out, c)
     }
```

- b. La demande de restore passe dans commitBatch, pour respecter l'ordre.
  - applier.go:22-26 :

```go
  type commitBatch struct {
     restore  core.Index  // >0: Restore this snapshot before entries
     from     core.NodeID // leader that sent it (hint for Restore)
     entries  []core.Entry
     results  map[core.Index]chan<- []byte // nil when none (always, on followers)
     snapshot bool                         // snapshot after applying this batch
  }
```

```
  - `loop.go` dans `step` : appeler `l.onCommit(ctx, c)` au lieu de `l.onCommit(ctx, c.Entries)`.
  - `loop.go:205-216` :

```

```go
  func (l *loop) onCommit(ctx context.Context, c *core.Commit) {
     ...
     b := commitBatch{
        restore:  c.Snapshot,
        from:     l.node.Status().Leader,
        entries:  c.Entries,
        snapshot: snapshot,
        results:  nil,
     }
     for _, e := range c.Entries {
```

- c. L'applier fait le restore avant l'apply.
  - applier.go:55-61 :

```go
        case b := <-a.applyc:
           if err := a.restore(ctx, b.from, b.restore); err != nil {
              return err // fatal: New restores on restart
           }
           if err := a.apply(b); err != nil {
              return err
           }
           if b.snapshot {
              a.snapshot(ctx)
           }
```

```
  - Nouvelle méthode, après `apply` :

```

```go
  // restore replaces the state machine with the snapshot at index, if it is ahead.
  func (a *applier) restore(ctx context.Context, from core.NodeID, index core.Index) error {
     if index <= a.applied {
        return nil
     }
     if err := a.snapshotter.Restore(ctx, from, index); err != nil {
        return fmt.Errorf("restore %d: %w", index, err)
     }
     a.applied = index
     return nil
  }
```

```
  - À supprimer : `restorec` (`applier.go:17`), `restoreReq` (`28-32`), le `case` (`41-53`) et `driver.go:123`.
```
