#!/usr/bin/env bash
set -euo pipefail

ETC_DIR="/tmp/trino-etc"
rm -rf "${ETC_DIR}"
mkdir -p "${ETC_DIR}"
cp -a /etc/trino/. "${ETC_DIR}/"

mkdir -p "${ETC_DIR}/catalog"
if [ -d "/opt/trino/catalog-templates" ]; then
    for template in /opt/trino/catalog-templates/*.properties; do
        [ -e "${template}" ] || continue
        cp "${template}" "${ETC_DIR}/catalog/"
    done
fi

BACKEND="$(printf '%s' "${STORAGE_BACKEND:-local}" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')"
[ -n "${BACKEND}" ] || BACKEND="local"

if [ "${BACKEND}" = "adls" ]; then
    : "${AZURE_STORAGE_ACCOUNT:?AZURE_STORAGE_ACCOUNT must be set when STORAGE_BACKEND=adls}"
    : "${AZURE_STORAGE_CONTAINER:?AZURE_STORAGE_CONTAINER must be set when STORAGE_BACKEND=adls}"

    DFS_SUFFIX="${AZURE_DFS_ENDPOINT_SUFFIX:-dfs.core.windows.net}"
    # Trino 440's AzureLocation.baseLocation() uses abfs:// (still connects over HTTPS)
    METASTORE_DIR="${TRINO_METASTORE_DIR:-abfs://${AZURE_STORAGE_CONTAINER}@${AZURE_STORAGE_ACCOUNT}.${DFS_SUFFIX}/metastore}"
    AUTH_TYPE="$(printf '%s' "${AZURE_STORAGE_AUTH_TYPE:-shared_key}" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')"
    [ -n "${AUTH_TYPE}" ] || AUTH_TYPE="shared_key"

    DELTA_PROPS="${ETC_DIR}/catalog/delta.properties"

    case "${AUTH_TYPE}" in
        shared_key|access_key)
            : "${AZURE_STORAGE_KEY:?AZURE_STORAGE_KEY must be set for shared_key authentication}"
            cat > "${DELTA_PROPS}" <<EOF
connector.name=delta_lake
hive.metastore=file
hive.metastore.catalog.dir=${METASTORE_DIR}
hive.metastore.disable-location-checks=true
delta.enable-non-concurrent-writes=true
delta.register-table-procedure.enabled=true
fs.native-azure.enabled=true
azure.auth-type=ACCESS_KEY
azure.access-key=\${ENV:AZURE_STORAGE_KEY}
EOF
            ;;
        oauth)
            : "${AZURE_TENANT_ID:?AZURE_TENANT_ID must be set for oauth authentication}"
            : "${AZURE_CLIENT_ID:?AZURE_CLIENT_ID must be set for oauth authentication}"
            : "${AZURE_CLIENT_SECRET:?AZURE_CLIENT_SECRET must be set for oauth authentication}"
            export AZURE_OAUTH_ENDPOINT="${AZURE_OAUTH_ENDPOINT:-https://login.microsoftonline.com/${AZURE_TENANT_ID}/oauth2/token}"
            cat > "${DELTA_PROPS}" <<EOF
connector.name=delta_lake
hive.metastore=file
hive.metastore.catalog.dir=${METASTORE_DIR}
hive.metastore.disable-location-checks=true
delta.enable-non-concurrent-writes=true
delta.register-table-procedure.enabled=true
fs.native-azure.enabled=true
azure.auth-type=OAUTH
azure.oauth.tenant-id=\${ENV:AZURE_TENANT_ID}
azure.oauth.client-id=\${ENV:AZURE_CLIENT_ID}
azure.oauth.secret=\${ENV:AZURE_CLIENT_SECRET}
azure.oauth.endpoint=\${ENV:AZURE_OAUTH_ENDPOINT}
EOF
            ;;
        *)
            echo "ERROR: Unsupported AZURE_STORAGE_AUTH_TYPE '${AUTH_TYPE}'. Expected 'shared_key' or 'oauth'." >&2
            exit 1
            ;;
    esac
elif [ "${BACKEND}" != "local" ]; then
    echo "ERROR: Unsupported STORAGE_BACKEND '${BACKEND}'. Expected 'local' or 'adls'." >&2
    exit 1
fi

if [ "${TRINO_DRY_RUN:-false}" = "true" ]; then
    echo "TRINO_DRY_RUN=true; generated ${ETC_DIR}/catalog/delta.properties"
    exit 0
fi

launcher_opts=(--etc-dir "${ETC_DIR}")
if ! grep -s -q 'node.id' "${ETC_DIR}/node.properties"; then
    launcher_opts+=("-Dnode.id=${HOSTNAME}")
fi

exec /usr/lib/trino/bin/launcher run "${launcher_opts[@]}" "$@"
