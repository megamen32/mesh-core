#!/bin/bash
# Run meshd as a system LaunchDaemon instead of a per-user LaunchAgent.
# macOS 15+ blocks LAN sends from LaunchAgents without the "Local Network"
# permission (EHOSTUNREACH); LaunchDaemons are exempt (Apple TN3179).
# meshd itself keeps running as the ordinary user, not as root.
#
#   sudo bash meshd-daemon.sh install     switch to the daemon
#   sudo bash meshd-daemon.sh uninstall   go back to the LaunchAgent
set -eu
label=com.mesh-core.meshd
daemon=/Library/LaunchDaemons/$label.plist

plist() { # user home
  cat <<P
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$label</string>
  <key>UserName</key><string>$1</string>
  <key>EnvironmentVariables</key><dict><key>HOME</key><string>$2</string></dict>
  <key>ProgramArguments</key><array>
    <string>$2/.local/bin/meshd-launch</string>
    <string>--config</string>
    <string>$2/.local/share/meshd/meshd.toml</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>$2/.local/share/meshd/meshd.log</string>
  <key>StandardErrorPath</key><string>$2/.local/share/meshd/meshd.log</string>
</dict></plist>
P
}

action="$1"
if [ "$action" = plist ]; then plist "$(id -un)" "$HOME"; exit; fi
[ "$(id -u)" = 0 ] || { echo "run with sudo"; exit 1; }
user="$SUDO_USER"; uid=$(id -u "$user")
home=$(dscl . -read "/Users/$user" NFSHomeDirectory | awk '{print $2}')
agent="$home/Library/LaunchAgents/$label.plist"

case "$action" in
install)
  launchctl bootout "gui/$uid/$label" 2>/dev/null || true
  launchctl disable "gui/$uid/$label"
  launchctl bootout "system/$label" 2>/dev/null || true
  sleep 2
  plist "$user" "$home" > "$daemon"
  chown root:wheel "$daemon"; chmod 644 "$daemon"
  launchctl enable "system/$label"
  launchctl bootstrap system "$daemon" ;;
uninstall)
  launchctl bootout "system/$label" 2>/dev/null || true
  rm -f "$daemon"; sleep 2
  launchctl enable "gui/$uid/$label"
  launchctl bootstrap "gui/$uid" "$agent" ;;
*) echo "usage: sudo bash $0 install|uninstall"; exit 1 ;;
esac
sleep 3
pgrep -fl "meshd.*--config" && echo "OK: $action"
