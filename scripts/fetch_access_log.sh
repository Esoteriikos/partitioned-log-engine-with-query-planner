#!/bin/sh
# Downloads the public access log and converts it to JSON lines in data/.
#
# Source:  https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html
#          NASA Kennedy Space Center WWW server, July 1995, collected by
#          Jim Dumoulin, contributed by Martin Arlitt and Carey Williamson.
# Licence: "The traces may be freely redistributed."
# The archive asks for no analysis beyond general traffic patterns, so the
# client addresses are left out of the converted file.
set -e
mkdir -p data
f=data/NASA_access_log_Jul95.gz
[ -f "$f" ] || curl -fsS --retry 3 -o "$f" https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
echo "199109ed0f273e095da6ccd5fc9dc4cd8bb58daa06d62135e62090fea9d27488 *$f" | sha256sum -c -
go run ./cmd/plog convert --out data/nasa.jsonl "$f"
