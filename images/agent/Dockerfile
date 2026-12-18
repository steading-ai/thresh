# The execution environment for one Thresh job: the unmodified, pinned
# buildkite-agent (docs/adr/0002-execution-model.md). Build it with
# `mise run image:agent`, which supplies the agentcache context that
# `mise run fetch` filled, so the build itself needs no network.
FROM alpine:3.24.4@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

ARG TARGETARCH
ARG AGENT_VERSION=4.15.0
ARG AGENT_SHA256_AMD64=ded4c8b12a73e9a16d8ad3374f592c440b98599a0ceccc5a54924f5d9c6215ab
ARG AGENT_SHA256_ARM64=9c972ab90e1153312af755fe47fee1f4200effff972234846251e0d353cacb03

# Signed Alpine packages fetched ahead of time and pinned by APK.lock; apk
# still verifies their signatures.
COPY --from=agentcache apk/${TARGETARCH}/ /tmp/apk/
RUN apk add --no-network /tmp/apk/*.apk \
 && rm -rf /tmp/apk

COPY --from=agentcache ${AGENT_VERSION}/buildkite-agent-linux-${TARGETARCH}-${AGENT_VERSION}.tar.gz /tmp/agent.tar.gz
RUN case "$TARGETARCH" in \
      amd64) sum="$AGENT_SHA256_AMD64" ;; \
      arm64) sum="$AGENT_SHA256_ARM64" ;; \
      *) echo "unsupported architecture $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && echo "$sum  /tmp/agent.tar.gz" | sha256sum -c - \
 && tar -xzf /tmp/agent.tar.gz -C /usr/local/bin ./buildkite-agent \
 && rm /tmp/agent.tar.gz \
 && buildkite-agent --version

# Prints the AWS identity a job's SDK resolves (docs/security.md
# "Workload identity"); build.sh compiles it from the checkout.
COPY --from=helpers thresh-aws-identity /usr/local/bin/thresh-aws-identity

# The agent's hooks (images/hooks), which every job sources.
COPY --from=hooks --chmod=0755 environment /etc/buildkite-agent/hooks/environment

RUN adduser -D -u 10001 -h /home/buildkite buildkite
COPY entrypoint.sh /usr/local/bin/thresh-agent-entrypoint
USER buildkite
WORKDIR /home/buildkite
ENV BUILDKITE_BUILD_PATH=/home/buildkite/builds

ENTRYPOINT ["/usr/local/bin/thresh-agent-entrypoint"]
