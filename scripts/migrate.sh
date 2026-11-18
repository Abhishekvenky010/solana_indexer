#!/usr/bin/env bash
# Apply migrations to Neon using the DIRECT (non-pooled) connection string.
set -euo pipefail
cd "$(dirname "$0")/.."

# shellcheck disable=SC1091
source .env 2>/dev/null || true
: "${DATABASE_URL_DIRECT:?set DATABASE_URL_DIRECT in .env}"

if command -v sqlx >/dev/null 2>&1; then
  sqlx migrate run --database-url "$DATABASE_URL_DIRECT" --source migrations
else
  # fallback: no sqlx-cli installed, apply raw SQL in order
  for f in migrations/*.sql; do
    echo "applying $f"
    psql "$DATABASE_URL_DIRECT" -v ON_ERROR_STOP=1 -f "$f"
  done
fi

echo "migrations applied"
