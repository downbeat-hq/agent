#!/usr/bin/env bash
# End-to-end test: installs the chart into the current kube context (a
# throwaway k3s cluster), applies e2e/cronjobs.yaml and waits until Downbeat
# (the real app or e2e/fakedownbeat) shows the runs through its API.
#
# Needs: kubectl, helm, go, the agent image already in the cluster.
#   DOWNBEAT_URL      Downbeat as the agent's pod reaches it, e.g. http://10.1.0.4:8080
#   DOWNBEAT_API_KEY  an editor (or admin) key
#   CHECK_URL         Downbeat as this machine reaches it (default DOWNBEAT_URL)
#   IMAGE_TAG         agent image tag in ghcr.io/downbeat-hq/agent (default e2e,
#                     image loaded into the cluster; with CHART set, the chart's own)
#   CHART             chart to install (default charts/downbeat-agent); set it to
#                     oci://ghcr.io/downbeat-hq/charts/downbeat-agent to test the
#                     published chart and image as an outside user pulls them
#   CHART_VERSION     version of CHART (default: the newest)
#   CLUSTER           cluster name to report (default e2e)
set -euo pipefail
cd "$(dirname "$0")/.."
: "${DOWNBEAT_URL:?set DOWNBEAT_URL}" "${DOWNBEAT_API_KEY:?set DOWNBEAT_API_KEY}"
CHECK_URL=${CHECK_URL:-$DOWNBEAT_URL}
CHART=${CHART:-}
if [ -z "$CHART" ]; then
  CHART=charts/downbeat-agent
  image=(--set image.tag="${IMAGE_TAG:-e2e}" --set image.pullPolicy=Never)
else
  image=(--set image.pullPolicy=Always)
  [ -n "${IMAGE_TAG:-}" ] && image+=(--set image.tag="$IMAGE_TAG")
  [ -n "${CHART_VERSION:-}" ] && image+=(--version "$CHART_VERSION")
fi
CLUSTER=${CLUSTER:-e2e}

dump() {
  echo "::group::agent logs"; kubectl -n downbeat logs deploy/downbeat-agent --tail=200 || true; echo "::endgroup::"
  echo "::group::cluster state"; kubectl get cronjobs,jobs,pods -A || true; echo "::endgroup::"
}
trap 'dump' ERR

kubectl apply -f e2e/cronjobs.yaml
kubectl create namespace downbeat --dry-run=client -o yaml | kubectl apply -f -
kubectl -n downbeat create secret generic downbeat-agent --from-literal=api-key="$DOWNBEAT_API_KEY" \
  --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install downbeat-agent "$CHART" -n downbeat --wait --timeout 3m \
  --set cluster="$CLUSTER" --set url="$DOWNBEAT_URL" --set existingSecret=downbeat-agent \
  "${image[@]}" --set logs.capture=failed --set syncInterval=1m
helm list -n downbeat
kubectl -n downbeat get deploy downbeat-agent -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'

go run ./e2e/check -url "$CHECK_URL" -cluster "$CLUSTER" -timeout "${TIMEOUT:-4m}"

# The agent may only read: it must not be able to change anything.
sa=system:serviceaccount:downbeat:downbeat-agent
for verb in create delete patch; do
  for res in cronjobs jobs pods; do
    if kubectl auth can-i "$verb" "$res" --as "$sa" -A >/dev/null 2>&1; then
      echo "e2e: the agent can $verb $res; it must be read-only" >&2; exit 1
    fi
  done
done
kubectl auth can-i list cronjobs --as "$sa" -A >/dev/null
echo "e2e: agent RBAC is read-only"
dump
echo "e2e: passed"
