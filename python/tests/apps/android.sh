#!/bin/zsh
# android.sh: today's Android app in an emulator made for the test, with the test network alone.
#
#   android.sh make                  a new emulator, started with no window, its radios switched off
#   android.sh point <node> <port>   install the app; before its first start, its settings; then its one interface row
#   android.sh show                  what the app has: its settings, its rows, the Reticulum config it wrote, the device's network
#   android.sh start                 bring the app to the front (its network starts then); logcat goes to logs/android-app.log
#                                    (it forwards the port named by the last `point` here, or by phone.sh for that device)
#   android.sh do distro|group ...   one operation of the app's own debug receivers (a debug build has them)
#   android.sh stop                  end the app
#   android.sh remove                stop the emulator and delete it
#
# Why `point` does what it does: an app of today that starts with no enabled interface row and
# "Default TCP" on joins public Reticulum hubs, and its node is production's unless one is set.
# So its settings file is written before the app has ever run (run-as, which a debug build
# allows), and the one row is then added by the app's own debug receiver. That is the app's first
# process; its network starts only when its screen is first shown, which `start` does.
#
# The emulator's radios are off (airplane mode, wifi and mobile data disabled) before the app is
# installed, so nothing in it reaches any network. The app reaches the test hub alone, through
# adb's reverse forwarding of one port: 127.0.0.1:<port> in the emulator is 127.0.0.1:<port> on
# the test computer.
#
# W is the working folder on the test computer: the app as built is in $W/apps/Retichat-android.
setopt nonomatch
W=${W:-$HOME/Offline/side-by-side-ws}
SDK=$HOME/Library/Android/sdk
export JAVA_HOME="/Applications/Android Studio.app/Contents/jbr/Contents/Home"
APK=$W/apps/Retichat-android/app/build/outputs/apk/debug/app-debug.apk
PKG=com.newendian.retichat
AVD=RFed-side-by-side
DEVICE=${DEVICE:-emulator-5580}     # another device, such as a phone that phone.sh has pointed: DEVICE=<serial> LOG=<file>
LOG=${LOG:-$W/logs/android-app.log}
D=$W/android/$DEVICE                # what is kept for that device: the port it was pointed at, copies of its settings and store
mkdir -p $D $W/logs
a() { $SDK/platform-tools/adb -s $DEVICE "$@" < /dev/null; }     # adb reads what is on its input: a script piped in would be eaten

receiver() {
  case $1 in
    distro) action=DEBUG_DISTRO; class=DistroDebugReceiver ;;
    group) action=DEBUG_GROUP; class=GroupDebugReceiver ;;
    *) echo "distro or group"; exit 2 ;;
  esac
  shift
  a shell am broadcast -f 0x20 -a $PKG.$action -n $PKG/.debug.$class "$@" 2>&1 | tail -1
}

show() {
  echo "--- the app's settings (shared_prefs/user_prefs.xml)"
  a shell "run-as $PKG cat shared_prefs/user_prefs.xml" 2>&1
  echo "--- its interface rows (databases/retichat.db, copied out and read here)"
  rm -rf $D/db && mkdir -p $D/db && a exec-out run-as $PKG tar cf - databases 2>/dev/null | tar xf - -C $D/db 2>/dev/null
  sqlite3 -header $D/db/databases/retichat.db "select id, name, type, enabled, configJson from interfaces" 2>&1
  echo "--- the Reticulum config the app wrote at its last start"
  a shell "run-as $PKG cat files/reticulum/config" 2>&1
  echo "--- the device's network: airplane mode $(a shell settings get global airplane_mode_on | tr -d '\r'), wifi $(a shell settings get global wifi_on | tr -d '\r'), mobile data $(a shell settings get global mobile_data | tr -d '\r')"
  a shell "dumpsys connectivity | grep -m1 -i 'Active default network'" 2>&1
  echo "--- ports forwarded from the device to this computer"
  a reverse --list
  echo "--- the app's process: $(a shell pidof $PKG | tr -d '\r')"
}

case $1 in
make)
  if $SDK/emulator/emulator -list-avds | grep -qx $AVD; then echo "the emulator $AVD is there already"; exit 1; fi
  echo no | $SDK/cmdline-tools/latest/bin/avdmanager create avd -n $AVD -k "system-images;android-36;google_apis;arm64-v8a" -d pixel_5 2>&1 | tail -2
  nohup $SDK/emulator/emulator -avd $AVD -port 5580 -no-window -no-audio -no-boot-anim -no-snapshot > $W/logs/emulator.log 2>&1 < /dev/null &
  a wait-for-device
  until [ "$(a shell getprop sys.boot_completed | tr -d '\r')" = 1 ]; do sleep 2; done
  a shell cmd connectivity airplane-mode enable
  a shell svc wifi disable
  a shell svc data disable
  echo "booted: Android $(a shell getprop ro.build.version.release | tr -d '\r'), airplane mode $(a shell settings get global airplane_mode_on | tr -d '\r')"
  ;;
point)
  NODE=$2; PORT=$3
  [ ${#NODE} = 32 ] && [ -n "$PORT" ] || { echo "usage: android.sh point <the node's identity hash, 32 hex> <port>"; exit 2; }
  [ "$(a shell settings get global airplane_mode_on | tr -d '\r')" = 1 ] || { echo "airplane mode is not on: nothing is installed"; exit 1; }
  if a shell pm list packages | grep -q "package:$PKG\$"; then echo "the app is installed already: this is done once, on a device made for the test"; exit 1; fi
  a install $APK 2>&1 | tail -1
  printf '%s\n' "<?xml version='1.0' encoding='utf-8' standalone='yes' ?>" "<map>" \
    "    <boolean name=\"default_tcp_enabled\" value=\"false\" />" \
    "    <boolean name=\"auto_interface_enabled\" value=\"false\" />" \
    "    <boolean name=\"rtnode_bluetooth_enabled\" value=\"false\" />" \
    "    <boolean name=\"filter_strangers\" value=\"false\" />" \
    "    <string name=\"rfed_node_identity_hash\">$NODE</string>" "</map>" > $D/user_prefs.xml
  $SDK/platform-tools/adb -s $DEVICE shell "run-as $PKG sh -c \"mkdir -p shared_prefs && cat > shared_prefs/user_prefs.xml\"" < $D/user_prefs.xml
  echo "--- before the app has ever run (its process: '$(a shell pidof $PKG | tr -d '\r')')"
  a shell "run-as $PKG cat shared_prefs/user_prefs.xml" | tr -d '\r' | diff - $D/user_prefs.xml \
    || { echo "its settings file is not as written: the app is taken off again, and nothing of it is started"; a uninstall $PKG; exit 1; }
  cat $D/user_prefs.xml
  a shell pm grant $PKG android.permission.POST_NOTIFICATIONS
  a logcat -c
  receiver distro --es op staging --es rfed $NODE --es host 127.0.0.1 --ei port $PORT
  sleep 3
  a logcat -d -v time -s DistroDebug | tail -4
  a shell am force-stop $PKG
  echo "$NODE $PORT" > $D/pointed
  show
  ;;
show)
  show
  ;;
start)
  read NODE PORT < $D/pointed || { echo "point the app first"; exit 1; }
  a shell "run-as $PKG cat shared_prefs/user_prefs.xml" | grep -q 'name="default_tcp_enabled" value="false"' || { echo "its settings do not have Default TCP off: not started"; exit 1; }
  a reverse tcp:$PORT tcp:$PORT > /dev/null
  pkill -f "adb -s $DEVICE logcat" 2>/dev/null
  nohup $SDK/platform-tools/adb -s $DEVICE logcat -v threadtime > $LOG 2>&1 < /dev/null &
  a shell input keyevent KEYCODE_WAKEUP
  a shell wm dismiss-keyguard
  a shell am start -n $PKG/.MainActivity 2>&1 | tail -1
  echo "started at $(date '+%m-%d %H:%M:%S'); the device's clock says $(a shell date '+%m-%d\ %H:%M:%S' | tr -d '\r'); logcat in $LOG"
  ;;
do)
  shift
  receiver "$@"
  ;;
stop)
  a shell am force-stop $PKG
  ;;
remove)
  pkill -f "adb -s $DEVICE logcat" 2>/dev/null
  a emu kill 2>&1 | tail -1
  sleep 5
  $SDK/cmdline-tools/latest/bin/avdmanager delete avd -n $AVD 2>&1 | tail -1
  rm -f $D/pointed
  ;;
*)
  sed -n '2,10p' $0
  ;;
esac
