#!/usr/bin/env bash
# Installs a built distribution as a systemd service, as its install.sh does it, and builds and runs
# its container image. For a machine that is thrown away afterwards: it needs root, through sudo, and
# leaves a user, a unit and a directory in /opt behind.
#
#   service-test.sh <relaymq-VERSION.tar.gz>
#
# Nothing before this starts the broker the way a customer's machine will: as another user, with
# another environment, by a program that decides from an exit status whether to try again.
set -u

archive="${1:?usage: service-test.sh <relaymq-VERSION.tar.gz>}"
step() { echo; echo "== $*"; }
fail() {
    echo "FAIL: $*" >&2
    sudo journalctl -u relaymq --no-pager -n 40 >&2
    if [ -n "${GITHUB_ACTIONS:-}" ]; then
        echo "::error title=Service test::$* / $(sudo journalctl -u relaymq --no-pager -o cat -n 5 | tr '\n' '|')"
    fi
    exit 1
}
# Until something is so, or half a minute has gone.
eventually() { for _ in $(seq 1 60); do "$@" > /dev/null 2>&1 && return 0; sleep 0.5; done; return 1; }
property() { systemctl show -p "$1" --value relaymq; }

[ -z "$(tar --numeric-owner -tvzf "$archive" | awk '$2 != "0/0"')" ] || fail "the archive gives its files to a user"
sudo tar -xzf "$archive" -C /opt || fail "could not unpack the archive"
home=$(find /opt -mindepth 1 -maxdepth 1 -type d -name 'relaymq-*' | head -n 1)
admin() { "$home/bin/relaymq-admin" "$@"; }

step "install"
sudo touch "$home/lib/planted.jar" && sudo chown 12345 "$home/lib/planted.jar" && sudo chmod 666 "$home/bin/relaymq"
sudo JAVA_HOME="${JAVA_HOME:?}" "$home/service/linux/install.sh" || fail "install.sh failed"
sudo systemd-analyze verify /etc/systemd/system/relaymq.service || fail "systemd finds fault with the unit"
[ "$(sudo stat -c '%U:%G %a' /etc/relaymq/relaymq.conf)" = "root:relaymq 640" ] || fail "the settings are not the service's alone to read"
[ -z "$(find "$home" ! -user root -o ! -type l -perm /022)" ] || fail "somebody other than root can change what the service runs"
sudo rm "$home/lib/planted.jar"
copied=$(mktemp -d); cp "$home/service/linux/install.sh" "$copied"
if sudo JAVA_HOME="$JAVA_HOME" "$copied/install.sh" 2> /dev/null; then fail "install.sh ran from outside a release"; fi

step "start, and keep a message"
sudo systemctl enable --now relaymq || fail "the service did not start"
eventually admin info || fail "the broker does not answer"
admin define ORDERS && admin put ORDERS order-1 || fail "the broker takes no message"
[ "$(ps -o user= -p "$(property MainPID)")" = relaymq ] || fail "the broker does not run as its own user"

step "kill it: it comes back by itself, with the message"
before=$(property MainPID)
sudo kill -9 "$before"
came_back() { [ "$(property MainPID)" != "$before" ] && [ "$(property MainPID)" != 0 ] && admin info; }
eventually came_back || fail "the broker was not started again"
admin get ORDERS --ack | grep -q order-1 || fail "the message is gone"

step "install over it: the settings stay"
echo '# mine' | sudo tee -a /etc/relaymq/relaymq.conf > /dev/null
sudo sed -i 's|^JAVA_HOME=.*|JAVA_HOME=/usr/lib/jvm/removed|; s|^RELAYMQ_OPTS=.*|RELAYMQ_OPTS=-Xmx300m|' /etc/relaymq/relaymq.env
sudo JAVA_HOME="$JAVA_HOME" "$home/service/linux/install.sh" > /dev/null || fail "a second install failed"
sudo grep -q '# mine' /etc/relaymq/relaymq.conf || fail "a second install replaced the settings"
grep -qx "JAVA_HOME=$JAVA_HOME" /etc/relaymq/relaymq.env || fail "a Java that has been removed is still the service's"
grep -qx 'RELAYMQ_OPTS=-Xmx300m' /etc/relaymq/relaymq.env || fail "a second install replaced the Java options"
sudo systemctl restart relaymq && eventually admin info || fail "the broker does not answer after a second install"

step "stop it: a stop that was asked for is not a failure"
sudo systemctl stop relaymq || fail "it did not stop"
[ "$(property Result)" = success ] || fail "a polite stop is recorded as $(property Result)"

step "settings it refuses: it says why, and does not try again"
echo 'port = abc' | sudo tee /etc/relaymq/relaymq.conf > /dev/null
sudo systemctl start relaymq
eventually systemctl is-failed relaymq || fail "a broker that refused to start is not failed"
sleep 7
[ "$(property ActiveState)" = failed ] || fail "a refused start is tried again"
sudo journalctl -u relaymq --no-pager -o cat | grep -q "relaymq.conf line 1: --port takes a port" \
    || fail "the reason is not in the journal"

step "a port somebody else has: it goes on trying, and has it in the end"
echo 'port = 7999' | sudo tee /etc/relaymq/relaymq.conf > /dev/null
python3 -c 'import socket, time
s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", 7999)); s.listen(); time.sleep(12)' &
sleep 1
sudo systemctl reset-failed relaymq
sudo systemctl start relaymq
eventually admin info || fail "a broker that could not have its port was not started again"
sudo systemctl stop relaymq

step "the container"
sudo docker build -q -t relaymq-test -f "$home/service/container/Dockerfile" "$home" || fail "the image does not build"
settings=$(mktemp -d); echo 'data = /var/lib/relaymq' > "$settings/relaymq.conf"
chmod 755 "$settings"; chmod 644 "$settings/relaymq.conf"
in_container() { sudo docker exec relaymq-test /opt/relaymq/bin/relaymq-admin "$@"; }
sudo docker run -d --name relaymq-test -v "$settings:/etc/relaymq:ro" -v relaymq-test:/var/lib/relaymq relaymq-test \
    || fail "the container does not start"
eventually in_container info || { sudo docker logs relaymq-test; fail "the broker in the container does not answer"; }
in_container define ORDERS && in_container put ORDERS order-2 || fail "the broker in the container takes no message"
sudo docker stop -t 60 relaymq-test > /dev/null
status=$(sudo docker inspect -f '{{.State.ExitCode}}' relaymq-test)
[ "$status" = 143 ] || fail "docker stop ended it with $status, and not by asking"
sudo docker start relaymq-test > /dev/null
eventually in_container info || fail "the container does not start again"
in_container get ORDERS --ack | grep -q order-2 || fail "the message did not outlive the container's stop"
sudo docker rm -f relaymq-test > /dev/null

echo; echo "PASS: $(basename "$archive") as a service and in a container"
