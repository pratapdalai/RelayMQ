#!/usr/bin/env bash
# Says why a build failed, on the run's summary page, as one annotation per failing test.
#
#   report-failures.sh [build log]
#
# The names are in the job's log already, several thousand lines down, and a job's log can only be
# read by somebody signed in with rights on the repository. An annotation can be read by whoever was
# told the build is red. It was written the day a build failed on one platform and passed on the
# other, on a commit that changed nothing but a version number, and the only public record of why
# was "Process completed with exit code 1".
#
# Always exits 0: it reports a failure, and must not become a second one.
set -u
log="${1:-}"

# One workflow command is one line, so the characters that would end it early are escaped.
escape() { sed -e 's/%/%25/g' -e 's/\r//g' | awk '{ printf "%s%%0A", $0 }'; }
unxml()  { sed -e 's/&#10;/\n/g' -e 's/&quot;/"/g' -e "s/&apos;/'/g" -e 's/&lt;/</g' -e 's/&gt;/>/g' -e 's/&amp;/\&/g'; }

found=0
while IFS= read -r report; do
    while IFS=$'\t' read -r test message; do
        found=$((found + 1))
        printf '::error title=Test failed%%3A %s::%s\n' "$test" "$(printf '%s' "$message" | unxml | escape)"
    done < <(awk '
        /<testcase / {
            name = $0; sub(/.* name="/, "", name); sub(/".*/, "", name)
            class = $0; sub(/.* classname="/, "", class); sub(/".*/, "", class)
        }
        /<(failure|error)[ >]/ {
            message = "(no message)"
            if ($0 ~ /message="/) { message = $0; sub(/.*message="/, "", message); sub(/" type=.*/, "", message); sub(/".*/, "", message) }
            print class "#" name "\t" substr(message, 1, 600)
        }' "$report")
done < <(find . -path '*/target/surefire-reports/TEST-*.xml' 2>/dev/null)

# A build can fail without a test failing: a dependency that would not download, a compiler error,
# a module that could not be packaged. Maven says which on its [ERROR] lines.
if [ "$found" -eq 0 ] && [ -n "$log" ] && [ -f "$log" ]; then
    errors=$(grep -E '^\[ERROR\]' "$log" | head -n 30)
    if [ -n "$errors" ]; then
        printf '::error title=Build failed, and no test did::%s\n' "$(printf '%s' "$errors" | escape)"
    fi
fi

# And a build can stop without failing at all. A broker that cannot close hangs, the job is cancelled
# at its time limit, and the class that was running never writes a report. It is the one the log
# says was started and never says was finished.
if [ -n "$log" ] && [ -f "$log" ]; then
    unfinished=$(awk '
        / Running com\./      { started[$NF] = 1 }
        /Tests run:.* -- in / { delete started[$NF] }
        END { for (class in started) print class }' "$log")
    if [ -n "$unfinished" ]; then
        printf '::error title=Started and never finished::%s\n' "$(printf '%s' "$unfinished" | escape)"
    fi
fi
echo "$found failing test(s) reported"
exit 0
