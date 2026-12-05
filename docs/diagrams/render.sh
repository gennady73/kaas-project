#!/bin/sh
# Renders every *.mmd in this folder to *.svg with mermaid-cli.
# Needs Node.js. Run from anywhere: sh docs/diagrams/render.sh
set -e
cd "$(dirname "$0")"
for f in *.mmd; do
  npx -y @mermaid-js/mermaid-cli@11 -q -c mermaid-config.json -b white -i "$f" -o "${f%.mmd}.svg" ${PUPPETEER_CONFIG:+-p "$PUPPETEER_CONFIG"}
done
