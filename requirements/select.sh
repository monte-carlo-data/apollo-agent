#!/bin/sh
# Prints the pip requirement arguments for the integrations an image ships.
#
#   select.sh all              -> -r requirements.txt (every integration, today's image)
#   select.sh snowflake[,...]  -> requirements/core.in plus requirements/<name>.in for each
#                                 name, constrained to the versions in requirements.txt
#
# Run from the directory holding requirements.txt and requirements/. Fails on a name with
# no requirements/<name>.in, so a typo cannot build an image without the integration.
set -eu
selection="${1:-all}"
if [ "$selection" = all ]; then
    echo "-r requirements.txt"
    exit 0
fi
args="-r requirements/core.in"
for name in $(echo "$selection" | tr ',' ' '); do
    if [ ! -f "requirements/$name.in" ] || [ "$name" = core ]; then
        echo "unknown integration in MCD_INTEGRATIONS: $name" >&2
        exit 1
    fi
    args="$args -r requirements/$name.in"
done
echo "$args -c requirements.txt"
