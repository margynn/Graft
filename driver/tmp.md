### 5. driver/loop.go

- Dans compaction :
  - Supprimer current \*Snapshot.
  - Remplacer ready chan \*Snapshot par ready chan core.Index (0 = échec, reset running).
  - Ajouter snapshotter Snapshotter.
- Dans loop.run :
  ```go
    case idx := <-l.compaction.ready:
        l.compaction.running = false
        if idx == 0 {
            continue
        }
        in = &core.Compact{Index: idx}
  ```
- Dans loop.snapshot (erreur non-fatale : log + reset running) :
  ```go
    func (l *loop) snapshot(ctx context.Context) error {
        idx, err := l.compaction.snapshotter.Snapshot(ctx)
        if err != nil {
            l.sender.log.Warn("snapshot failed", slog.Any("err", err))
            idx = 0
        }
        select {
        case l.compaction.ready <- idx:
        case <-ctx.Done():
        }
        return nil
    }
  ```
- Dans loop.onSend : appeler l.sender.deliver(ctx, env) sans snap.

### 6. driver/driver.go

- Ajouter sur D :
  - restorec chan<- restoreReq
  - restoring atomic.Bool
- Dans New : créer restorec := make(chan restoreReq, 1), le passer à D et applier, passer snapshotter à applier et loop.compaction.
- Dans Deliver :
  ```go
    func (d *D) Deliver(ctx context.Context, payload []byte) error {
        f, err := codec.DecodeFrame(payload)
        if err != nil {
            d.log.Warn("invalid payload dropped", slog.Any("err", err))
            return fmt.Errorf("driver: deliver: %w", err)
        }
        env := f.(*codec.Envelope).Envelope
        if m, ok := env.Message.(*core.InstallSnapshot); ok && m.Term >= d.Status().Term {
            d.installSnapshot(env, m)
            return nil
        }
        return d.submit(ctx, "deliver", &core.Receive{Envelope: env})
    }
  ```
- Ajouter installSnapshot (non-bloquant pour Deliver, au plus un Restore actif) :
  ```go
    func (d *D) installSnapshot(env core.Envelope, m *core.InstallSnapshot) {
        if !d.restoring.CompareAndSwap(false, true) {
            return // restore already in flight; leader will retry
        }
        d.spawn(func(ctx context.Context) error {
            defer d.restoring.Store(false)
            done := make(chan error, 1)
            select {
            case d.restorec <- restoreReq{from: env.From, index: m.LastIncludedIndex, done: done}:
            case <-ctx.Done():
                return nil
            }
            select {
            case err := <-done:
                if err != nil {
                    d.log.Warn("snapshot restore failed",
                        slog.Uint64("from", uint64(env.From)),
                        slog.Uint64("index", uint64(m.LastIncludedIndex)),
                        slog.Any("err", err),
                    )
                    return nil // non-fatal; leader retries
                }
            case <-ctx.Done():
                return nil
            }
            _ = d.submit(ctx, "install-snapshot", &core.Receive{Envelope: env})
            return nil
        })
    }
  ```
