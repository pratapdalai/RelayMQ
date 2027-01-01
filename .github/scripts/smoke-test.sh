#!/usr/bin/env bash
# Unpacks a built distribution and runs what is inside it: the broker and the administration CLI,
# as the scripts in bin/ start them, on a real port, through a hard kill and a restart.
#
#   smoke-test.sh <relaymq-VERSION.tar.gz | relaymq-VERSION.zip> [expected version]
#
# The unit tests run the broker's classes. This runs the thing a customer is handed, and exists
# because the two have differed: a start script that could not find its own jars, an archive whose
# scripts were not executable, and a packaged broker that reported its version as "development" all
# passed every test in the build. Needs java on PATH or JAVA_HOME, as the scripts themselves do.
set -u

archive="${1:?usage: smoke-test.sh <archive> [expected version]}"
out=""
expected_version="${2:-}"
port="${RELAYMQ_SMOKE_PORT:-17999}"

[ -f "$archive" ] || { echo "FAIL: no such archive: $archive" >&2; exit 1; }
work=$(mktemp -d) || exit 1
log="$work/broker.log"
broker=""

cleanup() {
    [ -n "$broker" ] && kill -9 "$broker" 2>/dev/null
    rm -rf "$work"
}
trap cleanup EXIT

fail() {
    echo "FAIL: $*" >&2
    if [ -n "${out:-}" ]; then
        echo "--- the last command printed" >&2
        printf '%s\n' "$out" >&2
    fi
    if [ -s "$log" ]; then
        echo "--- the broker's output" >&2
        tail -n 40 "$log" >&2
    fi
    # On GitHub the reason goes on the run's summary page as well as into the log, so that whoever
    # is told a build failed can see why without opening a job and scrolling. An annotation is one
    # line, so newlines are escaped the way workflow commands expect.
    if [ -n "${GITHUB_ACTIONS:-}" ]; then
        {
            echo "$* ($(uname -s), $(basename "$archive"))"
            [ -n "${out:-}" ] && printf 'the last command printed:\n%s\n' "$out"
            [ -s "$log" ] && { echo "the broker's output:"; tail -n 25 "$log"; }
        } | sed -e 's/%/%25/g' -e 's/\r//g' | awk 'BEGIN { printf "::error title=Smoke test failed::" } { printf "%s%%0A", $0 } END { print "" }'
    fi
    exit 1
}

step() { echo "--- $*"; }

# Runs the CLI, keeping what it printed and how it exited for the checks that follow.
admin() {
    out=$("$home/bin/relaymq-admin" --port "$port" "$@" 2>&1)
    status=$?
    printf '%s\n' "$out" | sed 's/^/    /'
}

expect_status() { [ "$status" -eq "$1" ] || fail "$2: expected exit status $1, got $status"; }
expect_output() { case "$out" in *"$1"*) ;; *) fail "$2: expected the output to contain '$1'" ;; esac; }

start_broker() {
    out=""
    : > "$log"
    "$home/bin/relaymq" "$@" >> "$log" 2>&1 &
    broker=$!
    for _ in $(seq 1 120); do
        grep -q 'RelayMQ listening' "$log" && return 0
        kill -0 "$broker" 2>/dev/null || fail "the broker exited while starting"
        sleep 0.5
    done
    fail "the broker did not start listening within a minute"
}

step "unpack $(basename "$archive")"
# A zip is unpacked with unzip where there is one and with the JDK's jar tool where there is not.
# The Windows runners' bash has no unzip, which the first run of this script there found out; a JDK
# is the one thing this script can count on, since nothing in the archive runs without it.
unpack_zip() {
    if command -v unzip > /dev/null 2>&1; then
        unzip -q "$1" -d "$work"
    else
        local jar=jar
        [ -n "${JAVA_HOME:-}" ] && jar="$JAVA_HOME/bin/jar"
        local absolute
        absolute="$(cd "$(dirname -- "$1")" && pwd)/$(basename -- "$1")" || return 1
        case "$(uname -s)" in CYGWIN*|MINGW*|MSYS*) absolute=$(cygpath -m "$absolute") ;; esac
        (cd "$work" && "$jar" xf "$absolute")
    fi
}
case "$archive" in
    *.tar.gz) out=$(tar -xzf "$archive" -C "$work" 2>&1) || fail "could not unpack the archive" ;;
    *.zip)    out=$(unpack_zip "$archive" 2>&1) || fail "could not unpack the archive" ;;
    *)        fail "expected a .tar.gz or a .zip, not $archive" ;;
esac
home=$(find "$work" -mindepth 1 -maxdepth 1 -type d -name 'relaymq-*' | head -n 1)
[ -n "$home" ] || fail "the archive has no relaymq-<version> directory at its root"

step "what the archive must contain"
for file in LICENSE README.md CHANGELOG.md THIRD-PARTY-NOTICES.txt licenses/Apache-2.0.txt \
            bin/relaymq bin/relaymq-admin bin/relaymq-passwd \
            bin/relaymq.cmd bin/relaymq-admin.cmd bin/relaymq-passwd.cmd \
            service/relaymq.conf service/linux/relaymq.service service/linux/install.sh \
            service/windows/install.ps1 service/windows/uninstall.ps1 \
            service/windows/RelayMqService.cs service/container/Dockerfile; do
    [ -f "$home/$file" ] || fail "$file is missing from the archive"
done
for script in relaymq relaymq-admin relaymq-passwd; do
    [ -x "$home/bin/$script" ] || fail "bin/$script is not executable"
    # A carriage return in a shell script is "bad interpreter" on Linux and invisible on Windows.
    if grep -q "$(printf '\r')" "$home/bin/$script"; then fail "bin/$script has Windows line endings"; fi
done
[ -x "$home/service/linux/install.sh" ] || fail "service/linux/install.sh is not executable"
if grep -q "$(printf '\r')" "$home"/service/linux/* "$home/service/container/Dockerfile" "$home/service/relaymq.conf"; then
    fail "a file for Linux has Windows line endings"
fi
ls "$home"/lib/relaymq-server-*.jar "$home"/lib/relaymq-client-*.jar "$home"/lib/relaymq-jms-*.jar \
    > /dev/null 2>&1 || fail "lib/ does not hold the broker, the client and the JMS provider"

step "the launcher's own refusals"
out=$("$home/bin/relaymq" --help 2>&1) || fail "--help did not exit 0"
case "$out" in *--max-queue-depth*) ;; *) fail "--help does not list the flags" ;; esac
out=$("$home/bin/relaymq" --data "$work/data" --max-connections 0 2>&1)
status=$?
[ "$status" -eq 2 ] || fail "a bad command line should exit 2, not $status"

step "the settings file it ships with"
out=$("$home/bin/relaymq" --config "$home/service/relaymq.conf" --data "$work/unmade" --check 2>&1) \
    || fail "the broker refuses the settings file it ships with"
case "$out" in *"the settings are good"*) ;; *) fail "--check does not say so" ;; esac
[ ! -e "$work/unmade" ] || fail "--check made a data directory"
printf 'port = %s\namqp-port = off\ndata = data\n' "$port" > "$work/relaymq.conf"

step "start the broker"
start_broker --data "$work/data" --port "$port" --amqp-port off

step "define a queue, put three messages, consume one"
admin define ORDERS;            expect_status 0 "define"
admin put ORDERS order-1;       expect_status 0 "put"
admin put ORDERS order-2;       expect_status 0 "put"
admin put ORDERS order-3;       expect_status 0 "put"
admin get ORDERS --ack;         expect_status 0 "get"; expect_output "order-1" "get"

step "what the broker says it is"
admin --json info;              expect_status 0 "info"
if [ -n "$expected_version" ]; then
    expect_output "\"version\":\"$expected_version\"" "info"
fi
case "$out" in *'"version":"development"'*) fail "a packaged broker must know its own version" ;; esac

step "refusals exit 1, a bad command line exits 2"
admin queue NO_SUCH_QUEUE;      expect_status 1 "an unknown queue"
admin no-such-command;          expect_status 2 "an unknown command"

step "kill the broker without warning, and start it on the same data, from a settings file"
kill -9 "$broker"; wait "$broker" 2>/dev/null
start_broker --config "$work/relaymq.conf"

step "the two messages nobody acknowledged are still there, in order"
admin get ORDERS --ack;         expect_status 0 "get after the kill"; expect_output "order-2" "recovery"
admin get ORDERS --ack;         expect_status 0 "get after the kill"; expect_output "order-3" "recovery"
admin queue ORDERS;             expect_status 0 "queue"
printf '%s\n' "$out" | grep -Eq '^depth +0$' || fail "the queue should be empty once both are consumed"

step "stop it politely"
kill "$broker"; wait "$broker" 2>/dev/null
broker=""

echo "PASS: $(basename "$archive")"
