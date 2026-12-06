#!/bin/zsh
# The rig of a device run with the nodes on Reticulum 1.6.2 and LXMF 1.3.2 (REPORT.md point 308),
# on one Mac, laid out as production is:
#
#   devices ─── the gateway ───┬── the old-version node (the program RFed-rust builds)
#                              ├── today's node (this repository, --no-stamp-announces --old-peering-keys)
#                              ├── the new node (this repository, stamping its announces)
#                              └── a stand-in push bridge (push_stand_in.py)
#
# The gateway is Reticulum-rust's rnsd, the program production's gateway runs. Devices join its
# listener for devices, in Reticulum's full mode, as production's devices reach it through
# public hubs; the nodes and the bridge join a second listener in gateway mode, as
# production's nodes join the gateway's [[RFed LAN]]. A phone joins by `adb reverse`, and a
# tablet on the house network through lan_relay.py. The gateway starts first: a node that
# announced before it started is a node it holds no links to.
#
#   rig.sh start            write each program's settings and start them, the gateway first
#   rig.sh restart today|new|bridge
#                           stop that program and start it again, on its settings as they are then
#   rig.sh status           what runs, and the nodes' addresses
#   rig.sh stop
#
# Everything is in a run folder of its own ($R), which `start` will not write over.

W=${W:-$HOME/Offline/rns162-devices}
R=${R:-$W/run}
PY=${PY:-$W/.venv/bin/python}
REPO=${REPO:-$W/RFed/python}
GATEWAY=${GATEWAY:-$HOME/Offline/pull-stall/Reticulum-rust-dc02cb4/target/release/rnsd}
OLD_NODE=${OLD_NODE:-$W/node/RFed/rust/target/release/rfed}
BRIDGE_IDENTITY=${BRIDGE_IDENTITY:-$W/bridge/identity}
DEVICES=${DEVICES:-47330}       # the gateway's listener for devices, on 127.0.0.1
NODES=${NODES:-47331}           # its listener for the nodes and the bridge, on 127.0.0.1
LAN_PORT=${LAN_PORT:-47332}     # lan_relay.py's, on the house network
LAN_IP=${LAN_IP:-$(ipconfig getifaddr en0)}
HERE=${0:A:h}

say() { print -r -- "$(date +%T) $*"; }

# Wait up to $3 seconds for the text $2 in the file $1, in its lines after line $4 (default 0).
# Says how long it took.
wait_for() {
  local file=$1 text=$2 bound=$3 after=${4:-0} start=$SECONDS
  until tail -n +$(( after + 1 )) "$file" 2>/dev/null | grep -qF -- "$text"; do
    (( SECONDS - start >= bound )) && { say "not within ${bound} s: \"$text\" in $file"; return 1; }
    sleep 0.2
  done
  say "after $(( SECONDS - start )) s: \"$text\" in ${file#$R/}"
}

lines() { [ -f $1 ] && wc -l < $1 | tr -d ' ' || print 0; }

listening() { lsof -nP -iTCP:$1 -sTCP:LISTEN >/dev/null 2>&1; }

# Start a program in the background, its output in $1/output.log and its process id in $1/pid.
# nohup and env each run the program in their own place, so the id is the program's.
run() {
  local folder=$1; shift
  cd $folder || return 1
  nohup "$@" >> $folder/output.log 2>&1 < /dev/null &
  print $! > $folder/pid
  cd - > /dev/null
  say "started ${folder#$R/} (pid $(cat $folder/pid)): $*"
}

# The address of `$2` (aspects joined by dots) for the identity in file $1.
address() {
  $PY -c 'import sys, RNS; i = RNS.Identity.from_file(sys.argv[1]); print(RNS.Destination.hash(i, *sys.argv[2].split(".")).hex())' $1 $2
}

python_node_rns() {
  mkdir -p $1/reticulum
  cat > $1/reticulum/config <<EOF
# As the NAS has it (deploy/nas/reticulum/config), with the gateway's listener on 127.0.0.1.
[reticulum]
  enable_transport = No
  share_instance = No
  panic_on_interface_error = No
  discover_interfaces = No

[logging]
  loglevel = 6

[interfaces]
  [[Gateway LAN]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = $NODES
EOF
}

# Start today's node or the new node: today's with the two options production's needs for the
# apps and the old-version node, the new one as the program comes.
start_node() {
  local node=$1 after=$(lines $R/$1/rfed.log) options=()
  [ $node = today ] && options=(--no-stamp-announces --old-peering-keys)
  run $R/$node env PYTHONPATH=$REPO $PY -m rfed --config $R/$node --rnsconfig $R/$node/reticulum \
    --logfile $R/$node/rfed.log $options
  wait_for $R/$node/rfed.log "is up" 60 $after
}

start_bridge() {
  local after=$(lines $R/bridge/output.log)
  run $R/bridge $PY $HERE/push_stand_in.py --identity $BRIDGE_IDENTITY --rnsconfig $R/bridge/reticulum
  wait_for $R/bridge/output.log "announced rfed.push" 120 $after
}

case $1 in
start)
  [ -e $R ] && { say "$R is there already: move it aside for a new run"; exit 1; }
  for program in $GATEWAY $OLD_NODE $PY; do [ -x $program ] || { say "not there: $program"; exit 1; }; done
  for port in $DEVICES $NODES $LAN_PORT; do listening $port && { say "port $port is taken"; exit 1; }; done
  mkdir -p $R/{gateway,old,today,new,bridge,relay}

  # Today's node and the new node get their identities first, so that each program's
  # settings can name the others' addresses.
  for node in today new; do
    $PY -c 'import sys, RNS; RNS.Identity().to_file(sys.argv[1])' $R/$node/identity
    for aspects in rfed.link rfed.node lxmf.propagation; do print "$node $aspects $(address $R/$node/identity $aspects)"; done
  done >> $R/addresses
  today_prop=$(awk '$1 == "today" && $2 == "lxmf.propagation" {print $3}' $R/addresses)
  # A node of this standard is listed by its link address, the old-version node by its rfed.node.
  today_link=$(awk '$1 == "today" && $2 == "rfed.link" {print $3}' $R/addresses)
  new_link=$(awk '$1 == "new" && $2 == "rfed.link" {print $3}' $R/addresses)

  cat > $R/gateway/config <<EOF
# The gateway: transport on, no shared instance, no interface discovery (the rig has no hubs).
[reticulum]
  enable_transport = Yes
  share_instance = No
  panic_on_interface_error = No
  discover_interfaces = No

[logging]
  loglevel = 5

[interfaces]
  [[Devices]]
    type = TCPServerInterface
    enabled = Yes
    listen_ip = 127.0.0.1
    listen_port = $DEVICES

  [[RFed LAN]]
    type = TCPServerInterface
    enabled = Yes
    listen_ip = 127.0.0.1
    listen_port = $NODES
    interface_mode = gateway
EOF
  run $R/gateway $GATEWAY --config $R/gateway
  for port in $DEVICES $NODES; do
    for i in {1..50}; do listening $port && break; sleep 0.2; done
    listening $port || { say "the gateway does not listen on $port"; exit 1; }
  done
  say "the gateway listens on $DEVICES and $NODES"

  cat > $R/old/config <<EOF
# The old-version node: the settings of rust/rfed-nas.config, with the gateway's listener for
# nodes as its one interface and no interface discovery (the rig has no hubs).
[reticulum]
  share_instance = No
  enable_transport = Yes
  panic_on_interface_error = No
  discover_interfaces = No

[interfaces]
  [[Gateway LAN]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = $NODES

[node]
  name = rfed
  announce_interval_minutes = 360
  announce_at_start = yes
  lxmf_propagation = yes
  lxmf_propagation_autopeer = yes

[storage]
  limit_mb = 2000
  channel_transfer_limit_mb = 100
  channel_sync_limit_mb = 1000

[peering]
  from_static_only = no
  peering_cost = 18
  owner_offline_secs = 90
  propagation_peers = $today_prop

[policy.default]
  stamp_cost = 8
  stamp_flexibility = 3
  deferred_queue_limit = 256
  allow_notify_registration = yes
  allow_subscription = yes
  trusted_backup_only = no

[policy.vip]
  stamp_cost = 4
  stamp_flexibility = 2
  deferred_queue_limit = 2048
  allow_notify_registration = yes
  allow_subscription = yes
  trusted_backup_only = no
EOF
  run $R/old $OLD_NODE --config $R/old
  wait_for $R/old/output.log "Federation Node active" 60 || exit 1
  sed -n -E 's/.*\[rfed\] (rfed\.[a-z.]+|lxmf\.propagation) dest hash: ([0-9a-f]{32}).*/old \1 \2/p' $R/old/output.log >> $R/addresses
  old_node=$(awk '$1 == "old" && $2 == "rfed.node" {print $3}' $R/addresses)
  old_prop=$(awk '$1 == "old" && $2 == "lxmf.propagation" {print $3}' $R/addresses)

  cat > $R/today/config <<EOF
# Today's node: production's settings (deploy/nas/config), with the rig's old-version node in
# both its lists, and LXMF's peering cost of 18, the old-version node's.
[node]
name = rfed

[policy.default]
stamp_cost = 8
stamp_flexibility = 3

[peering]
static_peers = $old_node, $new_link

[propagation]
static_peers = $old_prop
peering_cost = 18
EOF
  python_node_rns $R/today
  start_node today || exit 1

  cat > $R/new/config <<EOF
# The new node: it stamps its announces, lists today's node, and asks LXMF's peering cost of 18.
[node]
name = rfed-new

[policy.default]
stamp_cost = 8
stamp_flexibility = 3

[peering]
static_peers = $today_link

[propagation]
peering_cost = 18
EOF
  python_node_rns $R/new
  start_node new || exit 1

  python_node_rns $R/bridge
  start_bridge || exit 1

  # Apple's own Python takes connections from the house network without a question from the
  # firewall, so the relay runs on it.
  run $R/relay /usr/bin/python3 $HERE/lan_relay.py --listen $LAN_IP:$LAN_PORT --to 127.0.0.1:$DEVICES
  wait_for $R/relay/output.log "relaying" 10 || exit 1
  cat $R/addresses
  ;;
restart)
  [[ $2 = (today|new|bridge) ]] || { print "usage: rig.sh restart today|new|bridge"; exit 2; }
  pid=$(cat $R/$2/pid)
  kill -TERM $pid 2>/dev/null
  for i in {1..75}; do kill -0 $pid 2>/dev/null || break; sleep 0.2; done
  kill -0 $pid 2>/dev/null && { say "$2 ($pid) did not stop within 15 s"; exit 1; }
  say "$2 stopped"
  if [ $2 = bridge ]; then start_bridge; else start_node $2; fi
  ;;
status)
  for program in gateway old today new bridge relay; do
    pid=$(cat $R/$program/pid 2>/dev/null)
    if [ -n "$pid" ] && kill -0 $pid 2>/dev/null; then say "$program runs ($pid)"; else say "$program does not run"; fi
  done
  cat $R/addresses
  ;;
stop)
  for program in relay bridge new today old gateway; do
    pid=$(cat $R/$program/pid 2>/dev/null)
    [ -n "$pid" ] && kill -TERM $pid 2>/dev/null && say "stopping $program ($pid)"
  done
  ;;
*)
  print "usage: rig.sh start | restart today|new|bridge | status | stop"; exit 2
  ;;
esac
