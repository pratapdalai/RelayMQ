#!/usr/bin/env bash
# Runs a built distribution against a published release: each one's client against the other's
# broker, and then a cluster of the published release replaced by this one, a broker at a time, with
# a client writing to it all the way through.
#
#   interop-test.sh <relaymq-VERSION.tar.gz> [operations | cluster]
#
# Everything else in this repository that speaks for an older release was built from this tree. This
# is the one check in which the other end is what customers actually have, and nothing here can make
# it agree. It downloads that release, and fails if it cannot or if the file is not the one
# published; set RELAYMQ_RELEASED_ARCHIVE to a copy to run it without a network.
#
# Needs bash, curl, sha256sum and a JDK 21, on PATH or in JAVA_HOME. Takes about four minutes, nearly
# all of it the cluster: elections and read timeouts are measured on the wall clock.
set -u

# The release to be compatible with: the last one published. README, "Releasing", says when to move it.
released_version=0.2.1
released_sha256=1895afa7c8a7828c00458699d2702bb94cb4591da3ca656822e3cda5549256f5
released_protocol=13
released_url="https://github.com/pratapdalai/RelayMQ/releases/download/v$released_version/relaymq-$released_version.tar.gz"

archive="${1:?usage: interop-test.sh <archive> [operations | cluster]}"
part="${2:-all}"
first_port="${RELAYMQ_INTEROP_PORT:-18900}"

here="$(cd "$(dirname "$0")/../interop" && pwd)"
java=java; javac=javac
[ -n "${JAVA_HOME:-}" ] && { java="$JAVA_HOME/bin/java"; javac="$JAVA_HOME/bin/javac"; }
separator=:
work=$(mktemp -d) || exit 1
# A path in a class path is not one Git Bash translates for a Windows java.
case "$(uname -s)" in CYGWIN*|MINGW*|MSYS*)
    separator=';'; work=$(cygpath -m "$work"); here=$(cygpath -m "$here") ;;
esac
brokers=""

cleanup() {
    for broker in $brokers; do kill -9 "$broker" 2>/dev/null; done
    wait 2>/dev/null
    rm -rf "$work"
}
trap cleanup EXIT

fail() {
    echo "FAIL: $*" >&2
    [ -n "${GITHUB_ACTIONS:-}" ] && echo "::error title=Interoperability with $released_version::$*"
    exit 1
}

step() { echo "--- $*"; }

step "fetch and unpack $released_version, and unpack $(basename "$archive")"
released="${RELAYMQ_RELEASED_ARCHIVE:-}"
if [ -z "$released" ]; then
    # As this shell writes a path, not as Java does: tar takes the C: of a Windows one for a host name.
    released="$(cd "$work" && pwd)/released.tar.gz"
    curl -fsSL --retry 3 --max-time 120 -o "$released" "$released_url" \
        || fail "could not download $released_url"
fi
echo "$released_sha256  $released" | sha256sum -c - > /dev/null 2>&1 \
    || fail "$released is not the $released_version that was published"
mkdir "$work/old" "$work/new"
tar -xzf "$released" -C "$work/old" --strip-components=1 || fail "could not unpack $released"
tar -xzf "$archive" -C "$work/new" --strip-components=1 || fail "could not unpack $archive"
# Against the older jars, so that neither program can use what the older client does not have.
mkdir "$work/classes"
"$javac" -cp "$work/old/lib/*" -d "$work/classes" "$here"/*.java || fail "could not compile $here"

# operations <broker's home> <client's home> <port> <version to agree, or nothing>
operations() {
    local log="$work/broker-$3.log" broker status=1
    "$java" -Xmx256m -cp "$1/lib/*" com.relaymq.server.Launcher --data "$work/data-$3" \
        --port "$3" --amqp-port off > "$log" 2>&1 &
    broker=$!
    brokers="$brokers $broker"
    for _ in $(seq 1 120); do
        grep -q 'RelayMQ listening' "$log" && break
        kill -0 "$broker" 2>/dev/null || break
        sleep 0.5
    done
    "$java" -Xmx256m -cp "$2/lib/*$separator$work/classes" EveryOperation "$3" $4 && status=0
    # The other program in the box. Its answer is laid out for reading, so it is only looked over.
    "$java" -cp "$2/lib/*" com.relaymq.client.admin.AdminCli --port "$3" info 2>&1 \
        | grep -Eq '^protocol +v1' || { echo "relaymq-admin info did not say the protocol"; status=1; }
    kill -9 "$broker" 2>/dev/null
    wait "$broker" 2>/dev/null
    [ $status -eq 0 ] || tail -n 30 "$log"
    return $status
}

if [ "$part" != cluster ]; then
    step "the $released_version client against this broker"
    operations "$work/new" "$work/old" "$first_port" "" \
        || fail "the $released_version client cannot use this broker"
    step "this client against the $released_version broker"
    operations "$work/old" "$work/new" $((first_port + 1)) $released_protocol \
        || fail "this client cannot use a $released_version broker"
fi

if [ "$part" != operations ]; then
    step "a rolling upgrade from $released_version to this"
    {
        echo app-password | "$java" -cp "$work/old/lib/*" \
            com.relaymq.server.security.PasswordTool app app
        echo replica-password | "$java" -cp "$work/old/lib/*" \
            com.relaymq.server.security.PasswordTool replica broker
    } 2>/dev/null | tr -d '\r' > "$work/users.txt"
    printf '%s\n' 'app:*:admin,put,consume,browse' 'app:$broker:admin,browse' \
        'broker:$broker:replicate' > "$work/policy.txt"
    "$java" -Xmx256m -cp "$work/new/lib/*$separator$work/classes" RollingUpgrade \
        "$work/old" "$work/new" "$work/cluster" $((first_port + 10)) \
        || fail "the rolling upgrade from $released_version did not go through"
fi

echo "PASS: $(basename "$archive") with $released_version"
