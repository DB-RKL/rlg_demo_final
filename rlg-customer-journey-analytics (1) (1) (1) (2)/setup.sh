#!/usr/bin/env bash
set -euo pipefail

BOLD="\033[1m"
GREEN="\033[0;32m"
YELLOW="\033[0;33m"
CYAN="\033[0;36m"
RESET="\033[0m"

echo -e "${BOLD}Royal London GA4 Analytics Demo - Setup${RESET}"
echo "========================================="
echo ""

# ── Pre-flight checks ──────────────────────────────────────────────
command -v databricks >/dev/null 2>&1 || { echo "Error: 'databricks' CLI not found. Install from https://docs.databricks.com/dev-tools/cli/install.html"; exit 1; }
command -v python3 >/dev/null 2>&1   || { echo "Error: 'python3' not found."; exit 1; }

echo -e "${CYAN}Checking Databricks CLI authentication...${RESET}"
CURRENT_USER=$(databricks current-user me -o json 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin)['userName'])" 2>/dev/null) || {
    echo "Error: Databricks CLI is not authenticated."
    echo "Run 'databricks configure' or 'databricks auth login' first."
    exit 1
}
echo -e "  Authenticated as: ${GREEN}${CURRENT_USER}${RESET}"
echo ""

# ── Collect configuration ──────────────────────────────────────────
echo -e "${BOLD}Configuration${RESET}"
echo "Enter your workspace-specific values (or press Enter for defaults)."
echo ""

read -p "Unity Catalog name [press Enter to create 'rlg_demo_catalog']: " CATALOG
CATALOG="${CATALOG:-rlg_demo_catalog}"

read -p "SQL Warehouse ID (find in SQL Warehouses UI): " WAREHOUSE_ID
while [ -z "$WAREHOUSE_ID" ]; do
    echo "  Warehouse ID is required."
    read -p "SQL Warehouse ID: " WAREHOUSE_ID
done

read -p "Lakebase instance name [rlg-lakebase]: " LAKEBASE_NAME
LAKEBASE_NAME="${LAKEBASE_NAME:-rlg-lakebase}"

read -p "App name [rlg-demo]: " APP_NAME
APP_NAME="${APP_NAME:-rlg-demo}"

SCHEMA="ga4_analytics"
PG_DB="royal_london_app"

echo ""
echo -e "${BOLD}Summary${RESET}"
echo "  Catalog:            $CATALOG"
echo "  Schema:             $SCHEMA"
echo "  Warehouse ID:       $WAREHOUSE_ID"
echo "  Lakebase instance:  $LAKEBASE_NAME"
echo "  App name:           $APP_NAME"
echo ""
read -p "Proceed? [Y/n] " CONFIRM
CONFIRM="${CONFIRM:-Y}"
[[ "$CONFIRM" =~ ^[Yy] ]] || { echo "Aborted."; exit 0; }

echo ""

# ── Step 1: Create Lakebase instance ──────────────────────────────
echo -e "${CYAN}Step 1/4: Creating Lakebase instance '${LAKEBASE_NAME}'...${RESET}"

EXISTING_STATE=$(databricks database get-database-instance "$LAKEBASE_NAME" -o json 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('state',''))" 2>/dev/null || echo "")

if [ "$EXISTING_STATE" = "AVAILABLE" ]; then
    echo "  Instance already exists and is AVAILABLE."
elif [ -n "$EXISTING_STATE" ] && [ "$EXISTING_STATE" != "" ]; then
    echo "  Instance exists (state: $EXISTING_STATE), waiting..."
else
    databricks database create-database-instance "$LAKEBASE_NAME" \
        --capacity=CU_1 --enable-pg-native-login --no-wait >/dev/null 2>&1
    echo "  Instance creation initiated."
fi

echo "  Waiting for instance to be AVAILABLE (this can take 2-5 minutes)..."
for i in $(seq 1 40); do
    STATE=$(databricks database get-database-instance "$LAKEBASE_NAME" -o json 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin)['state'])")
    if [ "$STATE" = "AVAILABLE" ]; then
        break
    fi
    printf "  ."
    sleep 15
done
echo ""

LAKEBASE_HOST=$(databricks database get-database-instance "$LAKEBASE_NAME" -o json | python3 -c "import sys,json; print(json.load(sys.stdin)['read_write_dns'])")
echo -e "  ${GREEN}Lakebase ready: ${LAKEBASE_HOST}${RESET}"
echo ""

# ── Step 2: Patch configuration files ─────────────────────────────
echo -e "${CYAN}Step 2/4: Patching configuration files...${RESET}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ "$(uname)" == "Darwin" ]]; then
    SED_I="sed -i ''"
else
    SED_I="sed -i"
fi

for f in "$SCRIPT_DIR/databricks.yml" "$SCRIPT_DIR/app/app.yaml"; do
    eval "$SED_I" "s|__CATALOG__|${CATALOG}|g" "$f"
    eval "$SED_I" "s|__SCHEMA__|${SCHEMA}|g" "$f"
    eval "$SED_I" "s|__WAREHOUSE_ID__|${WAREHOUSE_ID}|g" "$f"
    eval "$SED_I" "s|__LAKEBASE_HOST__|${LAKEBASE_HOST}|g" "$f"
    eval "$SED_I" "s|__LAKEBASE_INSTANCE__|${LAKEBASE_NAME}|g" "$f"
    eval "$SED_I" "s|__LAKEBASE_DB__|${PG_DB}|g" "$f"
    eval "$SED_I" "s|__APP_NAME__|${APP_NAME}|g" "$f"
done

echo "  Updated databricks.yml"
echo "  Updated app/app.yaml"
echo ""

# ── Step 3: Deploy via DAB ────────────────────────────────────────
echo -e "${CYAN}Step 3/4: Deploying Databricks Asset Bundle...${RESET}"
databricks bundle deploy
echo -e "  ${GREEN}Bundle deployed.${RESET}"
echo ""

# ── Step 4: Run the data pipeline ─────────────────────────────────
echo -e "${CYAN}Step 4/4: Running data pipeline (this takes ~10 minutes)...${RESET}"
databricks bundle run rlg_setup_pipeline --no-wait

echo ""
echo "  Pipeline submitted. Monitor progress in the Databricks Jobs UI."
echo "  Once complete, your app will be serving live data."
echo ""

APP_URL=$(databricks apps get "$APP_NAME" -o json 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('url','(pending)'))" 2>/dev/null || echo "(deploying...)")

echo -e "${BOLD}=========================================${RESET}"
echo -e "${GREEN}Setup complete!${RESET}"
echo ""
echo -e "  App URL:  ${BOLD}${APP_URL}${RESET}"
echo -e "  Catalog:  ${CATALOG}.${SCHEMA}"
echo -e "  Lakebase: ${LAKEBASE_HOST}"
echo ""
echo "  Run 'databricks bundle run rlg_setup_pipeline' anytime to refresh data."
echo -e "${BOLD}=========================================${RESET}"
