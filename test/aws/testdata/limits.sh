#!/usr/bin/env bash
# The EC2 spec's limits probe (ec2_test.go): it prints the limits a job
# meets on its environment, each on a line of its own starting "limits:",
# for the spec to check against the image's (docs/development.md, "The EC2
# environment image"). It pulls nothing: the image podman builds on is
# dash and its libraries, imported from the environment.
set -euo pipefail

echo "limits: shell $(ulimit -Sn) $(ulimit -Hn)"
echo "limits: inotify $(cat /proc/sys/fs/inotify/max_user_instances) $(cat /proc/sys/fs/inotify/max_user_watches)"
echo "limits: disk $(df --output=size -B1M / | tail -n 1 | tr -d ' ')"

root=$(mktemp -d)
for f in /usr/bin/dash $(ldd /usr/bin/dash | grep -o '/[^ ]*'); do
  cp --parents "$f" "$root"
done
mkdir "$root/bin"
ln -s /usr/bin/dash "$root/bin/sh"
tar -C "$root" -c . | podman import - localhost/limits-probe >/dev/null

context=$(mktemp -d)
# The RUN step's shell expands $(ulimit), not this one.
# shellcheck disable=SC2016
printf 'FROM localhost/limits-probe\nRUN echo "limits: build $(ulimit -Sn) $(ulimit -Hn)"\n' >"$context/Containerfile"
podman build --no-cache --network none "$context" 2>&1 | grep '^limits: build '
# shellcheck disable=SC2016
podman run --rm localhost/limits-probe /bin/sh -c 'echo "limits: run $(ulimit -Sn) $(ulimit -Hn)"'
