#!/bin/zsh
# Puts the Retichat app on a real iPad on the rig (tests/apps/rig.sh) and back, with devicectl
# alone, so that no one has to touch the iPad. The app must be a build that devicectl may
# reach the data of (one installed by Xcode or devicectl), and the iPad must need no passcode.
#
#   ipad.sh before                         back up the app's two data folders, with the md5 of each file
#   ipad.sh point <node 32 hex> <host> <port>
#                                          switch off every interface row in the app's store and add
#                                          one to the rig (from a copy, put back while the app is stopped)
#   ipad.sh start                          start the app with Default TCP, AutoInterface and RTNode
#                                          Bluetooth off, the filter off and the rig's RFed node, as
#                                          launch arguments: its saved preferences stay as they are
#   ipad.sh stop
#   ipad.sh running                        the app's process id, where it runs
#   ipad.sh open <url>                     hand the running app a link, such as a contact's lxma:// link
#   ipad.sh driver build                   build tests/apps/simdriver for the iPad, signed for the team TEAM
#   ipad.sh drive '<json array>'           run simdriver's actions in the running app, and print what it saw
#   ipad.sh driver remove                  take the driver's two apps off the iPad
#   ipad.sh back                           put both folders back as backed up, and compare every file
#
# The app keeps its files in two folders: its own (its Reticulum identity and storage, its
# preferences, caches) and its app group's (the store, which the notification service extension
# shares). Both are copied whole, and put back by copying over what is there.
#
# Nothing is put back with devicectl's --remove-existing-content. With it, devicectl (Xcode 26.6)
# empties the folder that holds the destination, not the destination: putting back
# Library/Caches deleted every other folder in Library, and each folder put back that way
# deleted the ones put back before it. So a file the app makes during a test, which the backup
# does not have, stays; `back` lists it, as a difference in the files and folders.
#
# The driver is a UI test (XCUITest), so its runner is an app of its own on the iPad: the first
# drive installs it, and `driver remove` takes it off. It brings the app to the front, or starts
# it when it does not run, and a start of its own would have none of the launch arguments that
# keep the app off public hubs and production's node. So `open` and `drive` do nothing unless
# the app runs. With Xcode 26.6 and an iPad on iPadOS 27.2.1, `driver build` builds and signs
# the driver, and `drive` stops before it runs: xcodebuild says "Root install style is not
# supported on this device". A drive needs an Xcode that supports the iPad's iPadOS.

W=${W:-$HOME/Offline/rns162-devices}
# devicectl's identifier for the iPad, as `xcrun devicectl list devices` gives it. It is not read
# from DEVICE, which android.sh and phone.sh read for the phone's serial.
[ -n "$IPAD" ] || { print "IPAD=<devicectl's identifier for the iPad> ipad.sh ..."; exit 2; }
BUNDLE=${BUNDLE:-com.newendian.Retichat}
GROUP=${GROUP:-group.com.newendian.Retichat}
P=${P:-$W/ipad-$IPAD}
POINT_TOOL=${POINT_TOOL:-$W/ios/point-interfaces}
LOG=${LOG:-$W/logs/ipad-app.log}
HERE=${0:A:h}
DRIVER=${DRIVER:-$W/ipad-driver}                                     # the driver's build and its last run
DRIVER_APPS=(local.simdriver.host local.simdriver.uitests.xctrunner)   # simdriver/project.yml's ids, and the runner's

say() { print -r -- "$(date +%T) $*"; }
dc() { xcrun devicectl "$@" -q; }

# xcodebuild names a device by its UDID, devicectl by its own identifier.
udid() { xcrun devicectl device info details --device $IPAD 2>/dev/null | awk '/ udid:/ {print $NF; exit}'; }

apps() { xcrun devicectl device info apps --device $IPAD 2>/dev/null | awk 'f; /^-+ /{f=1}'; }

# Run a command in the logged-in user's GUI session, as a one-off launchd job, and wait up to $2
# seconds for it; its output goes to the file $1. codesign reaches the signing key only there:
# from an ssh session it fails with errSecInternalComponent.
in_gui() {
  local log=$1 bound=$2; shift 2
  local label=local.ipad-sh.$$ job=$DRIVER/job start=$SECONDS
  mkdir -p $DRIVER; rm -f $job.exit
  { print -r -- "cd ${(q)PWD}"; print -r -- "${(q)@} > ${(q)log} 2>&1"; print -r -- "print \$? > ${(q)job}.exit"; } > $job.sh
  cat > $job.plist <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>$label</string>
<key>ProgramArguments</key><array><string>/bin/zsh</string><string>$job.sh</string></array>
<key>RunAtLoad</key><true/>
</dict></plist>
PLIST
  launchctl bootstrap gui/$UID $job.plist || return 1
  until [ -s $job.exit ] || (( SECONDS - start >= bound )); do sleep 1; done
  launchctl bootout gui/$UID/$label 2> /dev/null
  [ -s $job.exit ] || { say "not ended within $bound s: $*"; return 1; }
  return $(cat $job.exit)
}

# The app's process id in PID, empty when it does not run. devicectl at times gives no list, which
# says nothing either way, and then the script stops there.
app_pid() {
  PID=$(running) || { say "devicectl listed no processes: whether the app runs is not known, so nothing is done"; exit 1; }
}

# Refuse unless the app runs: see the header.
runs_or_stop() { app_pid; [ -n "$PID" ] || { say "the app does not run: start it first (ipad.sh start)"; exit 1; }; }

# The launch arguments of every start: after `--` devicectl passes them to the app, which reads
# them as preferences of that run alone. Its saved preferences stay as they are.
launch_arguments() {
  read NODE HOST PORT < $P/pointed || { say "point the app first"; return 1; }
  ARGUMENTS=(-default_tcp_enabled NO -auto_interface_enabled NO -rtnode_bluetooth_enabled NO -filter_strangers NO
             -rfed_node_identity_hash $NODE)
}

# The process id of the app (not of its extension), or nothing; status 2 when devicectl gave no list.
running() {
  local out=$(mktemp) rc
  xcrun devicectl device info processes --device $IPAD --json-output $out > /dev/null 2>&1
  /usr/bin/python3 - $out <<'EOF'
import json, sys
try:
    listing = json.load(open(sys.argv[1]))["result"]["runningProcesses"]
except (OSError, ValueError, KeyError):
    sys.exit(2)
for p in listing:
    path = p.get("executable", "")
    if ".app/" in path and "/PlugIns/" not in path and path.rstrip("/").endswith("/Retichat"):
        print(p["processIdentifier"])
EOF
  rc=$?
  rm -f $out
  return $rc
}

# devicectl's own list of both folders, each line naming its folder.
listing() {
  xcrun devicectl device info files --device $IPAD --domain-type appDataContainer --domain-identifier $BUNDLE 2>/dev/null \
    | awk 'f; /^-+ /{f=1}' | sed 's/^/data: /'
  xcrun devicectl device info files --device $IPAD --domain-type appGroupDataContainer --domain-identifier $GROUP 2>/dev/null \
    | awk 'f; /^-+ /{f=1}' | sed 's/^/group: /'
}

# Copy both folders whole into $1, and write the md5 of every file into $1.md5.
pull() {
  local into=$1 top
  mkdir -p $into/data/{Documents,Library,tmp} $into/group/Library      # devicectl copies an empty folder only into one that is there
  for top in Documents Library tmp; do
    dc device copy from --device $IPAD --domain-type appDataContainer --domain-identifier $BUNDLE --source $top --destination $into/data/$top || return 1
  done
  dc device copy from --device $IPAD --domain-type appGroupDataContainer --domain-identifier $GROUP --source Library --destination $into/group/Library || return 1
  ( cd $into && find . -type f -print0 | xargs -0 md5 -r | sed 's| \./| |' | sort -k 2 ) > $into.md5
  listing > $into.files
  say "copied $(wc -l < $into.md5 | tr -d ' ') files into $into"
}

# Copy the folder $3 over $2 in the domain $1 (data or group): each of its files replaces the
# file of that name, and a file only the iPad has stays (see the note at the top).
push_back() {
  local domain=$1 place=$2 from=$3 type=appDataContainer id=$BUNDLE
  [ $domain = group ] && { type=appGroupDataContainer; id=$GROUP; }
  dc device copy to --device $IPAD --domain-type $type --domain-identifier $id --source $from --destination $place \
    && say "put back $domain: $place"
}

case $1 in
before)
  [ -e $P/before ] && { say "$P/before is there already: a backup is not written over"; exit 1; }
  app_pid; [ -n "$PID" ] && { say "the app runs: stop it first"; exit 1; }
  mkdir -p $P
  { date; xcrun devicectl device info apps --device $IPAD --bundle-id $BUNDLE 2>/dev/null | tail -1
    xcrun devicectl device info lockState --device $IPAD 2>/dev/null | grep -E "passcodeRequired|unlockedSinceBoot"; } > $P/before.txt
  pull $P/before || exit 1
  apps > $P/before.apps
  cat $P/before.txt
  ;;
point)
  NODE=$2; HOST=$3; PORT=$4
  [ ${#NODE} = 32 ] && [ -n "$HOST" ] && [ -n "$PORT" ] || { print "usage: ipad.sh point <the RFed node's identity hash> <host> <port>"; exit 2; }
  [ -e $P/before.md5 ] || { say "back the app up first"; exit 1; }
  [ -e $P/pointed ] && { say "pointed already: $(cat $P/pointed)"; exit 1; }
  app_pid; [ -n "$PID" ] && { say "the app runs: stop it first"; exit 1; }
  rm -rf $P/work && mkdir -p $P/work
  cp -Rp "$P/before/group/Library/Application Support" "$P/work/Application Support"
  $POINT_TOOL "$P/work/Application Support/default.store" "Side by side" $HOST $PORT || exit 1
  # Fold the write-ahead log into the store, so the three files that go back agree.
  sqlite3 "$P/work/Application Support/default.store" "PRAGMA wal_checkpoint(TRUNCATE);" > /dev/null || exit 1
  push_back group "Library/Application Support" "$P/work/Application Support" || exit 1
  print "$NODE $HOST $PORT" > $P/pointed
  say "pointed at $HOST:$PORT, RFed node $NODE"
  ;;
start)
  launch_arguments || exit 1
  nohup xcrun devicectl device process launch --device $IPAD --terminate-existing --console $BUNDLE -- \
    $ARGUMENTS >> $LOG 2>&1 < /dev/null &
  for i in {1..60}; do PID=$(running) && [ -n "$PID" ] && break; sleep 0.5; done
  [ -n "$PID" ] && say "started (pid $PID); its output in $LOG" || { say "it did not start: see $LOG"; exit 1; }
  ;;
stop)
  app_pid; [ -z "$PID" ] && { say "the app does not run"; exit 0; }
  stopping=$PID
  dc device process terminate --device $IPAD --pid $stopping
  for i in {1..40}; do app_pid; [ -z "$PID" ] && break; sleep 0.5; done
  [ -z "$PID" ] && say "stopped ($stopping)" || { say "still runs"; exit 1; }
  ;;
running)
  app_pid; print $PID
  ;;
open)
  [ -n "$2" ] || { print "usage: ipad.sh open <url>"; exit 2; }
  runs_or_stop
  launch_arguments || exit 1
  # The app that runs takes the link; the arguments go too, for a start that would happen all the same.
  dc device process launch --device $IPAD --payload-url "$2" $BUNDLE -- $ARGUMENTS && say "handed the app $2"
  ;;
driver)
  case $2 in
  build)
    # Xcode's own signing, with no -allowProvisioningUpdates: it takes a profile it already has
    # (the team's for any app id, which lists the iPad) and changes nothing in the team's account.
    [ -n "$TEAM" ] || { print "TEAM=<team id> ipad.sh driver build"; exit 2; }
    mkdir -p $DRIVER
    in_gui $DRIVER/build.log 900 xcodebuild -project $HERE/simdriver/SimDriver.xcodeproj -scheme DriverUITests \
      -destination "id=$(udid)" -derivedDataPath $DRIVER/dd build-for-testing CODE_SIGNING_REQUIRED=YES \
      CODE_SIGN_STYLE=Automatic CODE_SIGN_IDENTITY="Apple Development" DEVELOPMENT_TEAM=$TEAM
    say "driver build exit=$?"; grep -E "error:|BUILD" $DRIVER/build.log | tail -5
    ;;
  remove)
    for app in $DRIVER_APPS; do
      apps | grep -q " $app " && dc device uninstall app --device $IPAD $app && say "removed $app"
    done
    [ -e $P/before.apps ] && { diff <(apps) $P/before.apps > /dev/null && say "the iPad's apps are the ones it had" || say "the iPad's apps differ from $P/before.apps"; }
    ;;
  *) print "usage: ipad.sh driver build|remove"; exit 2 ;;
  esac
  ;;
drive)
  [ -n "$2" ] || { print "usage: ipad.sh drive '<json array of actions>'"; exit 2; }
  [ -d $DRIVER/dd ] || { say "build the driver first: ipad.sh driver build"; exit 1; }
  runs_or_stop
  rm -rf $DRIVER/result.xcresult
  in_gui $DRIVER/run.log 300 env TEST_RUNNER_DRIVER_CMDS="$2" xcodebuild -project $HERE/simdriver/SimDriver.xcodeproj \
    -scheme DriverUITests -destination "id=$(udid)" -derivedDataPath $DRIVER/dd -resultBundlePath $DRIVER/result.xcresult \
    test-without-building
  if grep -q DRIVER-OUT-BEGIN $DRIVER/run.log; then
    sed -n '/DRIVER-OUT-BEGIN/,/DRIVER-OUT-END/p' $DRIVER/run.log | sed '1d;$d'
  else
    say "the driver did not run: see $DRIVER/run.log"; grep -E "error|failed|DRIVER" $DRIVER/run.log | tail -8
  fi
  ;;
back)
  [ -e $P/before.md5 ] || { say "there is no backup in $P"; exit 1; }
  app_pid; [ -n "$PID" ] && { say "the app runs: stop it first"; exit 1; }
  for top in Documents tmp Library; do push_back data $top $P/before/data/$top || exit 1; done
  push_back group Library $P/before/group/Library || exit 1
  rm -rf $P/after $P/after.md5
  pull $P/after || exit 1
  if diff $P/before.md5 $P/after.md5 > $P/md5.diff; then
    say "md5: all $(wc -l < $P/before.md5 | tr -d ' ') files as backed up"
  else
    say "md5: these differ from the backup ($P/md5.diff):"; cat $P/md5.diff
  fi
  diff <(sed -E 's/ {2,}.*//' $P/before.files) <(sed -E 's/ {2,}.*//' $P/after.files) > /dev/null \
    && say "the same files and folders as before" \
    || say "the files and folders differ from before: compare $P/before.files and $P/after.files (a file the test made stays)"
  rm -f $P/pointed
  [ -e $P/before.apps ] && { diff <(apps) $P/before.apps > /dev/null && say "the iPad's apps are the ones it had" || say "the iPad's apps differ from $P/before.apps: is the driver still on it?"; }
  ;;
*)
  print "usage: ipad.sh before | point <node> <host> <port> | start | stop | running | open <url> | driver build|remove | drive '<json>' | back"; exit 2
  ;;
esac
