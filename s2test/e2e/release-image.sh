#!/bin/sh
# Checks that the release image stores data in its declared /var/lib/s2 volume, not in the container layer (#603).
set -u

image=${1:?usage: release-image.sh <image>}
name=s2-release-image-check

cleanup() {
	docker rm -fv "$name" >/dev/null 2>&1
}
cleanup
trap cleanup EXIT

docker run -d --pull=never --name "$name" -e S2_SERVER_BUCKETS=x "$image" >/dev/null || exit 1

found=no
for _ in 1 2 3 4 5 6 7 8 9 10; do
	if docker run --rm --volumes-from "$name" busybox test -d /var/lib/s2/x; then
		found=yes
		break
	fi
	sleep 1
done

diff=$(docker diff "$name") || { echo "FAIL: docker diff failed"; exit 1; }
if [ "$found" = yes ] && [ -z "$diff" ]; then
	echo "PASS: bucket x is in the image's /var/lib/s2 volume and the container layer is unchanged"
	exit 0
fi

echo "FAIL: bucket in volume: $found"
echo "container layer changes:"
echo "$diff"
docker logs "$name"
exit 1
