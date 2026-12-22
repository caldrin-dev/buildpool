#!/bin/bash
# Creates the Studio's Dagger engine, or replaces one with another definition and
# keeps its cache volume. It runs as root in the Colima guest and not on its own:
# linux.sh puts the worker bootstrap's ENGINE_IMAGE, engine_stop_seconds and
# engine_options above it, so both engines stop and start the same way.
: "${ENGINE_IMAGE:?}" "${engine_stop_seconds:?}" "${engine_options[0]:?}"

run_engine=(docker run -d --name dagger-engine "${engine_options[@]}"
    -v dagger-engine-cache:/var/lib/dagger -v /etc/buildpool/dagger-bin:/buildpool-bin:ro
    -v /var/lib/buildpool-engine:/buildpool-socket
    --env PATH=/buildpool-bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin)
engine_command=("$ENGINE_IMAGE" --group "$(getent group docker | cut -d: -f3)"
    --addr unix:///buildpool-socket/engine.sock --network-name dagger --network-cidr 10.87.0.0/16)
definition=$(printf '%s\n' "${run_engine[@]}" "${engine_command[@]}" | sha256sum | cut -d' ' -f1)

present=
current=
if docker container inspect dagger-engine >/dev/null 2>&1; then
    present=1
    current=$(docker container inspect -f '{{index .Config.Labels "buildpool.engine-definition"}}' dagger-engine)
fi
if [[ $current == "$definition" ]]; then
    running=$(docker container inspect -f '{{.State.Running}}' dagger-engine)
    # A socket a stopped engine left would pass for a serving one.
    if [[ $running != true ]]; then
        rm -f /var/lib/buildpool-engine/engine.sock
    fi
    docker start dagger-engine >/dev/null
else
    # Pull first: a failed pull then leaves the old engine running.
    docker pull -q "$ENGINE_IMAGE" >/dev/null
    if [[ -n $present ]]; then
        # An older container has Docker's 10 second stop timeout, so name ours.
        docker stop -t "$engine_stop_seconds" dagger-engine >/dev/null
        docker rm dagger-engine >/dev/null
    fi
    # A socket the old engine left would pass for the new one.
    rm -f /var/lib/buildpool-engine/engine.sock
    "${run_engine[@]}" --label "buildpool.engine-definition=$definition" "${engine_command[@]}" >/dev/null
fi
