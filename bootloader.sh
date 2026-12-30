#!/bin/bash
# Starts the agent. Switches to a downloaded version first, and back to the old one if it fails
bin=$HOME/.undergrid/bin
export UNDERGRID_BIN=$bin

if [ -d "$bin/next" ]; then
    touch "$bin/trial"
    if [ -d "$bin/current" ]; then
        rm -rf "$bin/previous"
        mv "$bin/current" "$bin/previous"
    fi
    mv "$bin/next" "$bin/current"
elif [ -e "$bin/trial" ] && [ -d "$bin/previous" ]; then
    # The agent removes this file once it works
    echo "The new version did not work, going back to the old one" >&2
    rm -rf "$bin/current"
    mv "$bin/previous" "$bin/current"
    rm "$bin/trial"
fi
if [ -e "$bin/trial" ]; then
    # A version that hangs does not exit by itself. The agent keeps this process ID
    (sleep 60; [ ! -e "$bin/trial" ] || kill -9 $$) > /dev/null 2>&1 &
fi
exec "$bin/current/agent" "$@"
