#!/usr/bin/env bash
# End-to-end test: installs the chart into the current kube context (a
# throwaway k3s cluster), applies e2e/cronjobs.yaml and waits until Downbeat
# (the real app or e2e/fakedownbeat) shows the runs through its API.
#
# Needs: kubectl, helm, go, the agent image already in the cluster.
#   DOWNBEAT_URL      Downbeat as the agent's pod reaches it, e.g. http://10.1.0.4:8080
#   DOWNBEAT_API_KEY  an editor (or admin) key
#   CHECK_URL         Downbeat as this machine reaches it (default DOWNBEAT_URL)
#   IMAGE_TAG         agent image tag in ghcr.io/downbeat-hq/agent (default e2e)
#   CLUSTER           cluster name to report (default e2e)
set -euo pipefail
cd "$(dirname "$0")/.."
: "${DOWNBEAT_URL:?set DOWNBEAT_URL}" "${DOWNBEAT_API_KEY:?set DOWNBEAT_API_KEY}"
CHECK_URL=${CHECK_URL:-$DOWNBEAT_URL}
IMAGE_TAG=${IMAGE_TAG:-e2e}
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
helm upgrade --install downbeat-agent charts/downbeat-agent -n downbeat --wait --timeout 3m \
  --set cluster="$CLUSTER" --set url="$DOWNBEAT_URL" --set existingSecret=downbeat-agent \
  --set image.tag="$IMAGE_TAG" --set image.pullPolicy=Never --set logs.capture=failed --set syncInterval=1m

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
