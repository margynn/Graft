## Performance 1:

- Le même suffixe est renvoyé à chaque tick. nextIndex n'avance qu'à l'ack, donc chaque heartbeat retransmet toutes les entrées non confirmées.
  - Solution → Avancer nextIndex de façon optimiste à l'envoi, avec un mode probe/replicate et une fenêtre d'envois en vol, comme le Progress d'etcd.
  - Tradeoff → Plus d'état côté leader.
