#!/bin/zsh
# phone.sh: today's Android app on a phone that is in use, put on the test network alone and put back.
#
#   phone.sh before                 write down what is on the phone, and back up the app's package file and
#                                   its whole data folder. Nothing on the phone is changed.
#   phone.sh point <node> <port>    radios off; the app as built installed over the one there, its data kept;
#                                   its settings and its one enabled interface row set. The app is not started.
#   (then android.sh with DEVICE=<serial> LOG=<file>: show, start, do, stop)
#   phone.sh back                   the package that was there, the data folder as it was backed up, the radios
#                                   as they were; and what shows it
#
# DEVICE names the phone (adb's serial). What is kept of it is in $W/phone-<serial>.
#
# A phone that is in use is not a device made for the test: its app has an identity, chats, a node and
# interface rows of its own. So:
#   - `before` copies the app's whole data folder (run-as, which a debug build allows) and the package
#     file itself, and `back` puts both back and compares every file with the copy.
#   - The radios (wifi, Bluetooth, mobile data) are switched off before anything of the app is changed,
#     and it is shown that the phone has no network. From then on the app can reach one thing: the port
#     that `android.sh start` forwards over the USB cable to the test computer's 127.0.0.1.
#   - The app's settings are changed in its file while it is stopped (Default TCP, AutoInterface and
#     RTNode Bluetooth off, the test node), and the app's own debug receiver then adds the one row and
#     switches every other row off. That receiver is the app's first process under the new build; the
#     radios are off by then, so whatever that process starts reaches nothing.
#   - The package installed over the one there must use the same store version: read that in the two
#     commits before this is run (`@Database(version = ...)`). A newer store would be changed for good.
setopt nonomatch
W=${W:-$HOME/Offline/side-by-side-ws}
HERE=$(cd "$(dirname "$0")" && pwd)
PY=$HERE/../../../.venv/bin/python
SDK=$HOME/Library/Android/sdk
APK=${APK:-$W/apps/Retichat-android/app/build/outputs/apk/debug/app-debug.apk}
PKG=com.newendian.retichat
[ -n "$DEVICE" ] || { echo "DEVICE=<adb's serial of the phone> phone.sh ..."; exit 2; }
P=$W/phone-$DEVICE
a() { $SDK/platform-tools/adb -s $DEVICE "$@" < /dev/null; }       # adb reads what is on its input: a script piped in would be eaten
setting() { a shell settings get global $1 | tr -d '\r'; }
network() { a shell "dumpsys connectivity" 2>/dev/null | grep -m1 -i "Active default network" | tr -d '\r'; }
installed() { a shell pm path $PKG | tr -d '\r' | sed 's/package://' | head -1; }

told() {      # what is on the phone, in words that can be compared before and after
  echo "phone: $(a shell getprop ro.product.model | tr -d '\r'), Android $(a shell getprop ro.build.version.release | tr -d '\r')"
  a shell "dumpsys package $PKG" | grep -E "versionName=|versionCode=|firstInstallTime=|lastUpdateTime=" | tr -d '\r' | sed 's/^ *//'
  echo "package file md5: $(a shell md5sum $(installed) | cut -d' ' -f1)"
  echo "radios: airplane $(setting airplane_mode_on), wifi $(setting wifi_on), mobile data $(setting mobile_data), bluetooth $(setting bluetooth_on)"
  echo "the app's process: '$(a shell pidof $PKG | tr -d '\r')'"
  echo "ports forwarded: '$(a reverse --list | tr -d '\r' | paste -s -d';' -)'"
}

sums() {      # every file of the app's data folder with its md5, by name
  a shell "run-as $PKG find . -type f -exec md5sum {} +" | tr -d '\r' | sort -k2
}

rows() {      # the interface rows in a copy of the data folder
  sqlite3 -header $1/databases/retichat.db "select id, name, type, enabled, configJson from interfaces" 2>&1
}

case $1 in
before)
  [ -e $P/before.tar ] && { echo "$P/before.tar is there already: a backup is not written over"; exit 1; }
  mkdir -p $P/before
  [ -z "$(a shell pidof $PKG | tr -d '\r')" ] || { echo "the app is running on the phone: its data would be copied while it changes. Nothing was done."; exit 1; }
  told | tee $P/before.txt
  echo "network: $(network)"
  a pull $(installed) $P/before.apk 2>&1 | tail -1
  a exec-out run-as $PKG tar cf - . > $P/before.tar
  tar xf $P/before.tar -C $P/before && echo "data folder: $(tar tf $P/before.tar | wc -l | tr -d ' ') entries, $(du -sh $P/before.tar | cut -f1)"
  sums > $P/before.md5; echo "files: $(wc -l < $P/before.md5 | tr -d ' ')"
  echo "$(setting airplane_mode_on) $(setting wifi_on) $(setting mobile_data) $(setting bluetooth_on)" > $P/radios
  echo "--- its settings (shared_prefs/user_prefs.xml), names and values that say where it joins"
  grep -oE "<[a-z]+ name=\"(rfed_node_identity_hash|rfed_lxmf_prop_override|default_tcp_enabled|auto_interface_enabled|rtnode_bluetooth_enabled|filter_strangers)\"[^>]*>[^<]*" $P/before/shared_prefs/user_prefs.xml
  echo "--- its interface rows"
  rows $P/before
  ;;
point)
  NODE=$2; PORT=$3
  [ ${#NODE} = 32 ] && [ -n "$PORT" ] || { echo "usage: phone.sh point <the node's identity hash, 32 hex> <port>"; exit 2; }
  [ -s $P/before.tar ] && [ -s $P/before.apk ] && [ -s $P/before.md5 ] || { echo "no backup in $P: phone.sh before comes first"; exit 1; }
  a shell am force-stop $PKG
  a shell svc wifi disable; a shell svc bluetooth disable; a shell svc data disable
  for i in 1 2 3 4 5 6 7 8 9 10; do network | grep -q "none" && break; sleep 1; done
  echo "radios: airplane $(setting airplane_mode_on), wifi $(setting wifi_on), mobile data $(setting mobile_data), bluetooth $(setting bluetooth_on); $(network)"
  network | grep -q "none" || { echo "the phone still has a network: nothing was installed or changed"; exit 1; }
  a install -r $APK 2>&1 | tail -1
  a shell "dumpsys package $PKG" | grep -E "versionName=" | tr -d '\r' | sed 's/^ *//'
  $PY - $P/before/shared_prefs/user_prefs.xml $P/user_prefs.xml $NODE <<'PY'
import re, sys
source, target, node = sys.argv[1:4]
text = open(source, encoding="utf-8").read()
def put(text, line, pattern):
    return re.sub(pattern, line, text, count=1) if re.search(pattern, text) else text.replace("</map>", line + "\n</map>")
for name in ("default_tcp_enabled", "auto_interface_enabled", "rtnode_bluetooth_enabled", "filter_strangers"):
    text = put(text, f'    <boolean name="{name}" value="false" />', rf'[ \t]*<boolean name="{name}" value="[a-z]+" />')
text = put(text, f'    <string name="rfed_node_identity_hash">{node}</string>',
           r'[ \t]*<string name="rfed_node_identity_hash">[^<]*</string>|[ \t]*<string name="rfed_node_identity_hash" ?/>')
open(target, "w", encoding="utf-8").write(text)
PY
  a shell am force-stop $PKG      # a process that an install may have started would write its own copy of the settings back
  $SDK/platform-tools/adb -s $DEVICE shell "run-as $PKG sh -c \"cat > shared_prefs/user_prefs.xml\"" < $P/user_prefs.xml
  a shell "run-as $PKG cat shared_prefs/user_prefs.xml" | tr -d '\r' | diff - $P/user_prefs.xml > /dev/null \
    || { echo "its settings file is not as written: nothing of the app is started. Run phone.sh back."; exit 1; }
  echo "--- its settings file, changed while the app is stopped (its process: '$(a shell pidof $PKG | tr -d '\r')'): what differs from the backup"
  diff $P/before/shared_prefs/user_prefs.xml $P/user_prefs.xml
  a logcat -c
  a shell am broadcast -f 0x20 -a $PKG.DEBUG_DISTRO -n $PKG/.debug.DistroDebugReceiver --es op staging --es rfed $NODE --es host 127.0.0.1 --ei port $PORT 2>&1 | tail -1
  sleep 4
  a logcat -d -v time -s DistroDebug | tail -2
  a shell am force-stop $PKG
  mkdir -p $W/android/$DEVICE && echo "$NODE $PORT" > $W/android/$DEVICE/pointed
  echo "pointed; the app is stopped (its process: '$(a shell pidof $PKG | tr -d '\r')'). Next: DEVICE=$DEVICE android.sh show, then start"
  ;;
back)
  [ -s $P/before.tar ] && [ -s $P/before.apk ] && [ -s $P/before.md5 ] && [ -s $P/radios ] || { echo "no backup in $P"; exit 1; }
  a shell am force-stop $PKG
  pkill -f "adb -s $DEVICE logcat" 2>/dev/null
  a reverse --remove-all
  a install -r -d $P/before.apk 2>&1 | tail -1
  a push $P/before.tar /data/local/tmp/side-by-side-before.tar 2>&1 | tail -1
  a shell chmod 644 /data/local/tmp/side-by-side-before.tar
  # The data folder as it was: what is there now is taken away first, so that nothing the test wrote stays.
  a shell am force-stop $PKG
  a shell "run-as $PKG sh -c 'cd /data/data/$PKG && find . -mindepth 1 -maxdepth 1 -exec rm -rf {} + && tar xf /data/local/tmp/side-by-side-before.tar && echo data folder put back'"
  a shell rm -f /data/local/tmp/side-by-side-before.tar
  a shell am force-stop $PKG
  sums > $P/after.md5
  if diff $P/before.md5 $P/after.md5 > $P/md5.diff; then echo "every file of the data folder is as in the backup: $(wc -l < $P/after.md5 | tr -d ' ') files"
  else echo "FILES DIFFER FROM THE BACKUP:"; head -20 $P/md5.diff; fi
  read airplane wifi data bluetooth < $P/radios       # a radio that was on and is off now is switched on again; none is touched otherwise
  [ "$wifi" != 0 ] && [ "$(setting wifi_on)" = 0 ] && a shell svc wifi enable
  [ "$bluetooth" != 0 ] && [ "$(setting bluetooth_on)" = 0 ] && a shell svc bluetooth enable
  [ "$data" = 1 ] && [ "$(setting mobile_data)" != 1 ] && a shell svc data enable
  for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do network | grep -q "none" || break; sleep 2; done
  a shell input keyevent KEYCODE_HOME
  told > $P/after.txt
  echo "--- before and after (the time of the last install differs, and nothing else should)"
  diff $P/before.txt $P/after.txt
  echo "network: $(network)"
  rm -rf $P/after && mkdir -p $P/after && a exec-out run-as $PKG tar cf - shared_prefs databases | tar xf - -C $P/after
  echo "--- its interface rows now"
  rows $P/after
  diff $P/before/shared_prefs/user_prefs.xml $P/after/shared_prefs/user_prefs.xml > /dev/null && echo "its settings file is as in the backup"
  ;;
*)
  sed -n '2,12p' $0
  ;;
esac
