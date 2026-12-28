# Sourced by the scripts here: installs the pinned Quint in target/quint, and goes there.
QUINT_VERSION=0.35.1
SPECS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="$(cd "$SPECS/../.." && pwd)/target/quint"
QUINT="$OUT/node_modules/.bin/quint"
export QUINT_HOME="$OUT/home"
# The scripts read Quint's output, which it colors on GitHub Actions
export FORCE_COLOR=0

mkdir -p "$OUT"
cd "$OUT"
if [ "$("$QUINT" --version 2>/dev/null)" != "$QUINT_VERSION" ]; then
  [ -f package.json ] || echo '{"private":true}' > package.json
  npm install --silent --save-exact --ignore-scripts "@informalsystems/quint@$QUINT_VERSION"
fi
