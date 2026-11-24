#!/bin/zsh
# ios.sh: today's iOS app in a simulator made for the test, with the test network alone.
#
#   ios.sh make                  a new simulator, with the app installed and never started
#   ios.sh point <node> <port>   before the app's first start: its one interface row and its settings
#   ios.sh show                  what the app has: its settings, its rows, the Reticulum config it wrote, its sockets
#   ios.sh start                 start the app; its console goes to logs/ios-app.log, each line with its time
#   ios.sh drive '<actions>'     press and type in the app (simdriver/drive.sh; the first call is `drive build`)
#   ios.sh stop                  end the app
#   ios.sh remove                delete the simulator
#
# Why `point` comes before the first start: an app of today that starts with no enabled interface
# row and "Default TCP" on joins public Reticulum hubs, and its node is production's unless one is
# set. So the row is written into the app's store (SeedInterfaces.swift), and the settings into its
# preferences, while the simulator is shut down and the app has never run. The same settings are
# given again on its command line at every start: an app reads those before its preferences file.
#
# W is the working folder on the test computer: the app as built is in $W/dd-ios, the store tool in
# $W/ios (SeedInterfaces.swift says how it is compiled).
setopt nonomatch
W=${W:-$HOME/Offline/side-by-side-ws}
HERE=$(cd "$(dirname "$0")" && pwd)
PY=$HERE/../../../.venv/bin/python
APP=$W/dd-ios/Build/Products/Release-iphonesimulator/Retichat.app
BUNDLE=com.newendian.Retichat
NAME="RFed-side-by-side"
mkdir -p $W/ios $W/logs
SIM=$(cat $W/ios/simulator 2>/dev/null)

containers() {
  DATA=$(xcrun simctl get_app_container $SIM $BUNDLE data)
  GROUP=$(xcrun simctl get_app_container $SIM $BUNDLE groups | awk '$1 == "group.com.newendian.Retichat" {print $2}')
  STORE="$GROUP/Library/Application Support/default.store"
  PLIST="$DATA/Library/Preferences/$BUNDLE.plist"
}

show() {
  containers
  echo "--- the app's preferences: $PLIST"
  plutil -p "$PLIST" 2>&1
  echo "--- its interface rows: $STORE"
  sqlite3 -readonly -header "$STORE" "select ZTYPE, ZNAME, ZTARGETHOST, ZTARGETPORT, ZENABLED from ZINTERFACECONFIGENTITY" 2>&1
  echo "--- the Reticulum config the app wrote at its last start"
  wrote=$(find "$DATA" "$GROUP" -name config -path "*eticulum*" 2>/dev/null)
  if [ -n "$wrote" ]; then echo "$wrote" | while read f; do echo "($f)"; cat "$f"; done; else echo "(none: the app has not started its network yet)"; fi
  echo "--- its sockets"
  PID=$(pgrep -f "Devices/$SIM/.*/Retichat.app/Retichat" | head -1)
  if [ -n "$PID" ]; then echo "(process $PID)"; lsof -nP -a -p $PID -i; else echo "(the app is not running)"; fi
}

case $1 in
make)
  if [ -n "$SIM" ] && xcrun simctl list devices | grep -q "$SIM"; then echo "the simulator is there already: $SIM"; exit 1; fi
  SIM=$(xcrun simctl create "$NAME" com.apple.CoreSimulator.SimDeviceType.iPhone-17 com.apple.CoreSimulator.SimRuntime.iOS-26-5) || exit 1
  echo $SIM > $W/ios/simulator
  xcrun simctl boot $SIM && xcrun simctl bootstatus $SIM -b | tail -1
  xcrun simctl install $SIM "$APP" || exit 1
  containers
  echo "simulator: $SIM"; echo "data: $DATA"; echo "group: $GROUP"
  ;;
point)
  NODE=$2; PORT=$3
  [ ${#NODE} = 32 ] && [ -n "$PORT" ] || { echo "usage: ios.sh point <the node's identity hash, 32 hex> <port>"; exit 2; }
  containers
  [ -d "$DATA" ] && [ -d "$GROUP" ] || { echo "the app's folders are not there: $DATA / $GROUP"; exit 1; }
  if [ -n "$(find "$DATA" "$GROUP" -path '*eticulum*' -print -quit 2>/dev/null)" ] || [ -e "$STORE" ] || [ -e "$PLIST" ]; then
    echo "the app has been started, or pointed, already: this is done once, before its first start"; exit 1
  fi
  xcrun simctl shutdown $SIM
  $W/ios/seed-interfaces "$STORE" "Side by side" 127.0.0.1 $PORT || exit 1
  mkdir -p "$(dirname "$PLIST")"
  /usr/libexec/PlistBuddy -c "Add :default_tcp_enabled bool false" -c "Add :auto_interface_enabled bool false" \
    -c "Add :rtnode_bluetooth_enabled bool false" -c "Add :filter_strangers bool false" \
    -c "Add :rfed_node_identity_hash string $NODE" "$PLIST" > /dev/null
  plutil -convert binary1 "$PLIST"
  echo "$NODE $PORT" > $W/ios/pointed
  xcrun simctl boot $SIM && xcrun simctl bootstatus $SIM -b | tail -1
  show
  ;;
show)
  show
  ;;
start)
  read NODE PORT < $W/ios/pointed || { echo "point the app first"; exit 1; }
  containers
  [ "$(/usr/libexec/PlistBuddy -c 'Print :default_tcp_enabled' "$PLIST" 2>&1)" = false ] || { echo "its preferences do not have Default TCP off: not started"; exit 1; }
  [ "$(sqlite3 -readonly "$STORE" 'select count(*) from ZINTERFACECONFIGENTITY' 2>&1)" = 1 ] || { echo "its store does not have one row: not started"; exit 1; }
  nohup $PY -u $HERE/console.py $W/logs/ios-app.log xcrun simctl launch --console-pty $SIM $BUNDLE \
    -default_tcp_enabled NO -auto_interface_enabled NO -rtnode_bluetooth_enabled NO -filter_strangers NO \
    -rfed_node_identity_hash $NODE > $W/logs/ios-console.err 2>&1 < /dev/null &
  echo "started; console in $W/logs/ios-app.log"
  ;;
drive)
  $HERE/simdriver/drive.sh $SIM $W/ios/driver "$2"
  ;;
stop)
  xcrun simctl terminate $SIM $BUNDLE
  ;;
remove)
  xcrun simctl shutdown $SIM 2>/dev/null
  xcrun simctl delete $SIM && rm -f $W/ios/simulator $W/ios/pointed && echo "simulator $SIM deleted"
  ;;
*)
  sed -n '2,12p' $0
  ;;
esac
