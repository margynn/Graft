package main

/*
 High level : ce que voit un utilisateur du cluster
 - Le cluster est vu comme un tout. Les commandes suivent le leader automatiquement.
 - kv put <k> <v>
 - kv get <k>
 - kv del <k>
 - cluster status : vue agrégée (leader, term, santé)
 - cluster transfer <id>
 - cluster add <id> / cluster remove <id>
 - Ces commandes correspondent à l'API d'admin. C'est la partie qui pourra plus tard fonctionner à distance.

 Low level : un nœud précis ou l'infrastructure
 - Ici on vise un nœud explicitement, et on contourne la redirection.
 - node <id> status : rôle, term, commit, applied
 - node <id> kill / node <id> restart
 - node <id> dump : l'état de la state machine
 - node <id> log [n] : les entrées du log

 Transverse
 - watch : les événements de rôle et de leader
 - help [cmd] : affiche par défaut le high level seulement. help --all montre aussi le low level.
 - quit
*/
