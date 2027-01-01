# An image of this release. Build it from the directory the release was unpacked to:
#
#   docker build -t relaymq -f service/container/Dockerfile .
#
# and give it a directory of settings, with a relaymq.conf in it, and a volume for the messages:
#
#   docker run -d --name relaymq --restart unless-stopped -p 7999:7999 -p 5672:5672 \
#       -v /etc/relaymq:/etc/relaymq:ro -v relaymq-data:/var/lib/relaymq relaymq
#
# Mount the directory, as here, and not the files in it one by one: a container goes on seeing the file it
# was given after another has taken its place, so the broker would never find a renewed certificate.
#
# Docker starts it again whatever it stopped with, settings the broker refuses included, so if it keeps
# starting, "docker logs relaymq" has the reason.
#
# In a container "only this machine" is only this container, so the settings need "bind = 0.0.0.0", and
# the broker will not do that without users and a policy. The files have to be readable by user 10001.
FROM eclipse-temurin:21-jre

RUN groupadd --gid 10001 relaymq \
    && useradd --uid 10001 --gid 10001 --home-dir /var/lib/relaymq --shell /usr/sbin/nologin relaymq \
    && install -d -o relaymq -g relaymq -m 0750 /var/lib/relaymq

COPY bin /opt/relaymq/bin
COPY lib /opt/relaymq/lib
COPY LICENSE THIRD-PARTY-NOTICES.txt /opt/relaymq/
COPY licenses /opt/relaymq/licenses

USER relaymq
WORKDIR /var/lib/relaymq
VOLUME /var/lib/relaymq
ENV RELAYMQ_OPTS="-XX:MaxRAMPercentage=50 -XX:+ExitOnOutOfMemoryError"
EXPOSE 7999 5672 9900 9099

# Docker waits ten seconds before it kills; "docker stop -t 120" gives a busy broker longer. Nothing
# acknowledged is lost either way.
STOPSIGNAL SIGTERM
ENTRYPOINT ["/opt/relaymq/bin/relaymq"]
CMD ["--config", "/etc/relaymq/relaymq.conf"]
