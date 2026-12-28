### 5. driver/applier.go

- Ajouter wait sur appliedGate :

```go
  func (g *appliedGate) wait(ctx context.Context, idx core.Index) error {
     for {
        g.mu.Lock()
        if g.applied >= idx {
           g.mu.Unlock()
           return nil
        }
        ch := g.ch
        g.mu.Unlock()

        select {
        case <-ch:
        case <-ctx.Done():
           return ctx.Err()
        }
     }
  }
```

### 6. driver/loop.go + driver/driver.go

- Dans loop :
  - Ajouter readc <-chan readReq et reads map[uint64]chan \*core.Result.
  - Dans onResult(r \*core.Result) :

```go
  if ch, ok := l.reads[r.ID]; ok {
     delete(l.reads, r.ID)
     ch <- r
     return
  }
  // sinon logique existante l.inflight[r.ID]
```

- Dans D (driver/driver.go) :

```go
  func (d *D) ReadIndex(ctx context.Context) (core.Index, error) {
     id := d.cmdID.Add(1)
     ch := make(chan *core.Result, 1)
     // envoie readReq{id, ch} sur d.readc
     // attend r := <-ch (ou ctx.Done / d.ctx.Done)
     if !r.Accepted() {
        return 0, &NotLeaderError{Leader: r.Leader}
     }
     if err := d.gate.wait(ctx, r.Index); err != nil {
        return 0, err
     }
     return r.Index, nil
  }
```
