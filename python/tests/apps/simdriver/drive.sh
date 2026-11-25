#!/bin/zsh
# drive.sh <simulator id> <folder> '<json array of actions>'
#
# Runs the actions in the Retichat app in that simulator and prints what the driver saw.
# The folder is a working folder outside this repository: the driver's build goes there
# (dd/), and so do cmds.json, out.txt, run.log and the screenshots.
#
#   drive.sh <simulator id> <folder> build     builds the driver once, for that simulator
D=$(cd "$(dirname "$0")" && pwd)
SIM=$1; DIR=$2
mkdir -p "$DIR"
if [ "$3" = build ]; then
  xcodebuild -project "$D/SimDriver.xcodeproj" -scheme DriverUITests -destination "id=$SIM" \
    -derivedDataPath "$DIR/dd" build-for-testing > "$DIR/build.log" 2>&1
  echo "driver build exit=$?"; grep -E "error:|BUILD" "$DIR/build.log" | tail -5
  exit 0
fi
printf '%s' "$3" > "$DIR/cmds.json"; rm -f "$DIR/out.txt"
TEST_RUNNER_DRIVER_DIR="$DIR" xcodebuild -project "$D/SimDriver.xcodeproj" -scheme DriverUITests -destination "id=$SIM" \
  -derivedDataPath "$DIR/dd" test-without-building > "$DIR/run.log" 2>&1
cat "$DIR/out.txt" 2>/dev/null || { echo "no out.txt"; grep -E "error:|failed|DRIVER" "$DIR/run.log" | tail -8; }
