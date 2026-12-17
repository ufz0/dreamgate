#!/usr/bin/env bash
# Rebuild the dreamgate image from scratch and swap the running container onto it.
#
# The build runs without cache, so every layer is made again even where nothing looks changed. The
# running container is stopped only after the build has succeeded — a build that fails leaves it and
# its image alone — and the replaced image is removed once the new one is in place, so nothing is
# deleted before the new build is known to be good.
set -euo pipefail

cd "$(dirname "$0")"

# Remember what the image is now, before the tag moves, so the replaced one can be found after the
# build. Empty when no dreamgate image exists yet, as on a fresh machine.
old_image_id=""
if ! old_image_id="$(docker image inspect --format '{{.Id}}' dreamgate 2>/dev/null)"; then
  old_image_id=""
fi

echo "==> Building the dreamgate image without cache"
docker compose build --no-cache

new_image_id="$(docker image inspect --format '{{.Id}}' dreamgate)"

echo "==> Stopping the running container"
# down removes the container as well as stopping it, which is what lets the replaced image go
# afterwards; the database in ./data stays where it was.
docker compose down

if [ -n "$old_image_id" ] && [ "$old_image_id" != "$new_image_id" ]; then
  # An image store may have reclaimed the old one already: on the containerd store an image that
  # loses its tag with no reference left is removed at once. A container of another project still
  # using it is the one case the image is left in place for.
  if ! docker image inspect "$old_image_id" >/dev/null 2>&1; then
    echo "==> The replaced image is gone already"
  elif [ -n "$(docker ps -aq --filter ancestor="$old_image_id")" ]; then
    echo "==> A container still uses the replaced image; it was left in place"
  else
    echo "==> Removing the replaced image $old_image_id"
    docker image rm "$old_image_id"
  fi
fi

echo "==> Starting the container on the new image"
docker compose up -d
docker compose ps