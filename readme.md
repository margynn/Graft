# Graft

[Raft](raft.pdf) consensus in Go.

Features done:

- pre-vote
- check quorum
- fast-log backtracking
- leadership transfer

Features planed:

- quorum read (easy)
- non voting replica / learners
- snapshot / compaction
- membership change
- optimistic replication
- lease read (difficult)

Optimistic replication:

- Le même suffixe est renvoyé à chaque tick. nextIndex n'avance qu'à l'ack, donc chaque heartbeat retransmet toutes les entrées non confirmées.
  - Solution → Avancer nextIndex de façon optimiste à l'envoi, avec un mode probe/replicate et une fenêtre d'envois en vol, comme le Progress d'etcd.
  - Tradeoff → Plus d'état côté leader.

```txt
 Le scénario
 - Le leader a compacté son log jusqu'à 100 : les entrées 1 à 100 n'existent plus.
 - Le follower B est en retard, il n'a que jusqu'à 40.
 - Le leader ne peut pas lui envoyer les entrées 41 à 100 avec un AppendEntries, il doit lui envoyer le snapshot.

 Le déroulé
 1. OK - Cœur du leader : il voit nextIndex[B] = 41 <= 100 et émet SendSnapshot{To: B, Index: 100}. C'est le nouvel output.
 2. Driver du leader : il lit le snapshot de la state machine et l'envoie à B, en chunks si besoin.
 3. Driver de B : il reçoit les chunks, les réassemble et les écrit sur disque.
 4. Driver de B : une fois que tout est là, il appelle le cœur avec Receive(InstallSnapshot{Index: 100, Term: …}), sans les données.
 5. Cœur de B :
     - il ajuste son log (snapshotIndex = 100) ;
     - il passe commitIndex à 100 ;
     - il émet Restore{Index: 100}, l'autre nouvel output, qui veut dire « charge le snapshot dans ta state machine » ;
     - il répond au leader : « j'ai jusqu'à 100 ».
 6. Cœur du leader : il reçoit la réponse et reprend les AppendEntries normaux à partir de 101.

 Ce que ça règle
 - Le cœur ne voit jamais []byte ni chunk, donc Offset/Data/Done disparaissent du message.
 - Il reste pur et sans I/O, et les tests restent simples.

 Ce que tu dois coder dans le cœur, par ordre
 1. onInstallSnapshot (follower), l'étape 5. C'est le plus important.
 2. Restore, un nouvel output dans io.go.
 3. SendSnapshot dans sendAppendEntries (leader), l'étape 1.
```
