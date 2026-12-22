### 1. driver/interfaces.go

- Supprimer import "io" et type Snapshot struct.
- Remplacer Snapshotter par :

  ```go
    // Snapshotter persists and restores the state managed by StateMachine.
    // Snapshot transfer and retention are owned by the implementation, outside the driver.
    type Snapshotter interface {
        // Snapshot persists a consistent view of StateMachine and returns its applied index.
        // Must be durable before returning. Apply may run concurrently.
        Snapshot(ctx context.Context) (graft.Index, error)

        // Restore fetches the snapshot at index (from peer `from` or external store) and
        // atomically replaces StateMachine's state so LastApplied returns index.
        // The driver pauses Apply until Restore returns.
        Restore(ctx context.Context, from graft.NodeID, index graft.Index) error
    }
  ```

### 2. driver/internal/codec/

- Supprimer driver/internal/codec/snapshot.go et driver/internal/codec/snapshot_test.go.
- Dans driver/internal/codec/frame.go (et frame_test.go) :
  - Supprimer Chunk, Ack, kindChunk, kindAck et leurs cases dans EncodeFrame / DecodeFrame.
  - Conserver uniquement Envelope (kindEnvelope).

### 3. driver/net.go

- Supprimer snapshotter de sender.
- Supprimer sendSnapshot, chunkSize, chunk, readChunks et les imports fmt, io, iter.
- Simplifier deliver :
  ```go
    func (s *sender) deliver(ctx context.Context, env graft.Envelope) {
        if err := s.sendFrame(ctx, env.To, &codec.Envelope{Envelope: env}); err != nil {
            s.log.Debug("send failed",
                slog.Uint64("to", uint64(env.To)),
                slog.Any("err", err),
            )
        }
    }
  ```

### 4. driver/applier.go

- Ajouter snapshotter Snapshotter et restorec <-chan restoreReq sur applier :
  ```go
    type restoreReq struct {
        from  graft.NodeID
        index graft.Index
        done  chan error
    }
  ```
- Dans applier.run, traiter restorec dans le même select (garantit l'exclusion mutuelle avec Apply sans mutex) :
  ```go
    case req := <-a.restorec:
        if req.index <= a.applied {
            req.done <- nil
            continue
        }
        err := a.snapshotter.Restore(ctx, req.from, req.index)
        if err == nil {
            a.applied = req.index
        }
        req.done <- err
  ```

### 5. driver/loop.go

- Dans compaction :
  - Supprimer current \*Snapshot.
  - Remplacer ready chan \*Snapshot par ready chan graft.Index (0 = échec, reset running).
  - Ajouter snapshotter Snapshotter.
- Dans loop.run :
  ```go
    case idx := <-l.compaction.ready:
        l.compaction.running = false
        if idx == 0 {
            continue
        }
        in = &graft.Compact{Index: idx}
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
        if m, ok := env.Message.(*graft.InstallSnapshot); ok && m.Term >= d.Status().Term {
            d.installSnapshot(env, m)
            return nil
        }
        return d.submit(ctx, "deliver", &graft.Receive{Envelope: env})
    }
  ```
- Ajouter installSnapshot (non-bloquant pour Deliver, au plus un Restore actif) :
  ```go
    func (d *D) installSnapshot(env graft.Envelope, m *graft.InstallSnapshot) {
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
            _ = d.submit(ctx, "install-snapshot", &graft.Receive{Envelope: env})
            return nil
        })
    }
  ```
