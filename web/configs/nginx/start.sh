#!/bin/sh
# Starts nginx with the canary split (D6.2) from CANARY_WEIGHT, percent 0..100.
#   sh start.sh       - start of the container, weight from CANARY_WEIGHT
#   sh start.sh 25    - change the weight of the running nginx (reload: open WebSockets stay)
# nginx config cannot read environment variables and split_clients refuses 0 %.
set -eu

weight="${1:-${CANARY_WEIGHT:-0}}"
mkdir -p /etc/nginx/generated
out=/etc/nginx/generated/canary.conf

case "$weight" in
  ''|*[!0-9]*) echo "CANARY_WEIGHT must be a whole number 0..100, got '$weight'" >&2; exit 1 ;;
esac

if [ "$weight" -eq 0 ]; then
  echo 'map $host $pool { default app; }' > "$out"
elif [ "$weight" -ge 100 ]; then
  echo 'map $host $pool { default canary; }' > "$out"
else
  cat > "$out" <<EOF
split_clients "\${http_authorization}\${remote_addr}" \$pool {
  ${weight}% canary;
  *          app;
}
EOF
fi
echo "canary weight: ${weight}%"
if [ "$#" -gt 0 ]; then
  nginx -t -q
  exec nginx -s reload
fi
exec nginx -g 'daemon off;'
