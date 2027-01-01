#!/bin/sh
# Installs this RelayMQ as a systemd service called relaymq. Run it as root, from where the release is
# to stay:
#
#   sudo /opt/relaymq-<version>/service/linux/install.sh
#
# Makes the user "relaymq", /etc/relaymq with the settings, and the unit. Settings that are already
# there are left as they are, so running the script of a newer release is how a service is moved to it.
# It starts nothing.
set -eu

fail() { echo "install.sh: $*" >&2; exit 1; }

[ "$(id -u)" -eq 0 ] || fail "run this as root"
command -v systemctl > /dev/null 2>&1 || fail "this system has no systemd"
home=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd -P)
# What is there is about to be made root's, so it had better be a release.
[ -f "$home/bin/relaymq" ] && [ -d "$home/lib" ] && [ -f "$home/service/relaymq.conf" ] \
    || fail "run this from the release it came in; $home is not one"
hidden() { case "$1" in /home/*|/root/*|/tmp/*|/var/tmp/*) return 0 ;; esac; return 1; }
if hidden "$home"; then fail "the service cannot see $home; move the release somewhere like /opt first"; fi
case "$home" in
    *[!A-Za-z0-9/._+-]*)
        fail "move the release somewhere without spaces or signs in its path; it is in $home" ;;
esac

# The user's JAVA_HOME is not the service's, so the java found now is written down for it.
if [ -n "${JAVA_HOME:-}" ]; then
    java="$JAVA_HOME/bin/java"
else
    java=$(command -v java) || fail "Java 21 is needed; set JAVA_HOME or put java on the PATH (sudo clears both; try: sudo JAVA_HOME=... $0)"
fi
[ -x "$java" ] || fail "there is no java at $java"
if hidden "$java" || hidden "$(readlink -f "$java")"; then
    fail "the service cannot see $(readlink -f "$java"); install Java for the whole machine, and name that with JAVA_HOME"
fi
version_of() { "$1" -version 2>&1 | sed -n 's/.*version "\([0-9]*\).*/\1/p' | head -n 1; }
major=$(version_of "$java")
[ "${major:-0}" -ge 21 ] || fail "Java 21 or newer is needed, and $java is ${major:-of an unknown version}"
# As it was named, and not where its links lead: that is often a directory with the exact version in its
# name, which the next update of Java removes. Found as /usr/bin/java, it makes a JAVA_HOME of /usr.
java_home=$(dirname -- "$(dirname -- "$java")")

if ! id relaymq > /dev/null 2>&1; then
    useradd --system --user-group --home-dir /var/lib/relaymq --shell /usr/sbin/nologin relaymq
fi
# An archive unpacked as root can belong to whoever has the number of the user who made it, and what is
# in here is what the service runs.
chown -R root:root "$home"
chmod -R go-w "$home"

# The user file holds password hashes, and a key file a key: the service reads them, nobody else does.
install -d -o root -g relaymq -m 0750 /etc/relaymq
if [ ! -e /etc/relaymq/relaymq.conf ]; then
    install -o root -g relaymq -m 0640 "$home/service/relaymq.conf" /etc/relaymq/relaymq.conf
fi
if [ ! -e /etc/relaymq/relaymq.env ]; then
    {
        echo "# The Java the broker runs on, and options for it. -Xmx2g gives it 2 GB of memory; without one"
        echo "# it takes a quarter of the machine's. The other option is what has the broker started again"
        echo "# if that is not enough."
        echo "JAVA_HOME=$java_home"
        echo "RELAYMQ_OPTS=-XX:+ExitOnOutOfMemoryError"
    } > /etc/relaymq/relaymq.env
    chmod 0644 /etc/relaymq/relaymq.env
else
    kept=$(sed -n 's/^JAVA_HOME=//p' /etc/relaymq/relaymq.env | tail -n 1)
    kept_major=$([ -x "$kept/bin/java" ] && version_of "$kept/bin/java" || true)
    if [ "${kept_major:-0}" -lt 21 ]; then
        echo "install.sh: there is no Java 21 at the JAVA_HOME in /etc/relaymq/relaymq.env, ${kept:-which is not set}; it is $java_home now"
        sed -i '/^JAVA_HOME=/d' /etc/relaymq/relaymq.env
        echo "JAVA_HOME=$java_home" >> /etc/relaymq/relaymq.env
    fi
fi
sed "s|@HOME@|$home|" "$home/service/linux/relaymq.service" > /etc/systemd/system/relaymq.service
chmod 0644 /etc/systemd/system/relaymq.service
systemctl daemon-reload

cat <<DONE
installed: $home as the service relaymq
settings:  /etc/relaymq/relaymq.conf    (Java: /etc/relaymq/relaymq.env)
messages:  /var/lib/relaymq

  systemctl enable --now relaymq      start it, now and with the machine
  systemctl restart relaymq           after a change, or after installing a newer release
  journalctl -u relaymq               what it says
DONE
