# Downbeat agent for Kubernetes

The Downbeat agent watches a Kubernetes cluster's CronJobs and reports every
run to [Downbeat](https://downbeat.sh), the hosted monitor for scheduled jobs.
You get one Downbeat check per CronJob, kept in step with the cluster, and an
alert when a run fails, runs too long, or never happens.

- **No changes to your jobs.** The agent reads CronJobs, Jobs and Pods; it
  never touches them. Each Job's start, finish, exit code and run time is
  reported as it happens.
- **Checks follow the cluster.** A new CronJob gets a check with the same
  schedule and time zone; a changed schedule is followed; a suspended CronJob
  pauses its check; a deleted CronJob deletes it.
- **Missed runs are caught by Downbeat**, not the agent: if the CronJob does
  not run (scheduler trouble, `startingDeadlineSeconds`, quota, an agent or a
  whole cluster that is down), the check goes down at its deadline.
- **Read-only, minimal RBAC**: `get`/`list`/`watch` on CronJobs and Jobs,
  `list` on Pods (for exit codes). Container logs are **not** read unless
  you turn log capture on.

## Install

1. In Downbeat, open **Settings**, add a service account with the **editor**
   role and create an API key for it.
2. Store the key and install the chart:

   ```sh
   kubectl create namespace downbeat
   kubectl -n downbeat create secret generic downbeat-agent --from-literal=api-key=dbk_...
   helm install downbeat-agent oci://ghcr.io/downbeat-hq/charts/downbeat-agent \
     -n downbeat --set cluster=prod --set existingSecret=downbeat-agent
   ```

3. Within a minute the CronJobs show up as checks in Downbeat, and the
   cluster on the **Clusters** page.

The free plan includes one cluster.

## Settings

Chart values (see [`values.yaml`](charts/downbeat-agent/values.yaml)):

| Value | Default | What it does |
| --- | --- | --- |
| `cluster` | (required) | the cluster's name in Downbeat |
| `existingSecret` / `apiKey` | | the API key, from a Secret (key `api-key`) or inline |
| `namespaces` | all | watch only these namespaces (gets a Role in each instead of a ClusterRole) |
| `optIn` | `false` | `true`: only CronJobs annotated `downbeat.sh/monitor: "true"` |
| `alerts.emails`, `alerts.channelIds` | | who new checks alert; default: whoever made the key's service account and every alert channel |
| `logs.capture` | `off` | `failed` or `all`: send the last `logs.lines` lines of the run's pod with the report (adds `pods/log` read access) |
| `syncInterval` | `5m` | how often the full CronJob list is sent (changes are sent within seconds anyway) |
| `url` | `https://app.downbeat.sh` | the Downbeat app |

Annotations on a CronJob tune its check:

| Annotation | Example | Meaning |
| --- | --- | --- |
| `downbeat.sh/monitor` | `"false"` | leave this CronJob out (or opt it in with `"true"` when `optIn` is on) |
| `downbeat.sh/name` | `Nightly backup` | the check's name (default `namespace/name`) |
| `downbeat.sh/grace` | `10m` | how late a run may be before the check goes down (default 5 minutes) |
| `downbeat.sh/max-runtime` | `1h` | longest a run may take; defaults to the Job's `activeDeadlineSeconds` |

Settings the annotations leave out (grace, maximum run time, name, alerts)
can be changed in Downbeat, and the agent keeps them. Schedule and time zone
always follow the CronJob.

## How runs are reported

For each Job made by a watched CronJob the agent sends Downbeat a start ping
when the Job starts and, when it ends, a ping with the exit code of its pod
(`0` succeeded, anything else failed), or a failure with the Job's reason
(for example `DeadlineExceeded`) when no pod has one. The Job's name is the
run id shown with its pings. Run time is measured from the start ping.
Overlapping runs of a CronJob are not kept apart: a finish ends the run that
started last.

Pings go out in order, one at a time, and each is retried for up to 30
minutes while Downbeat cannot be reached. Downbeat counts a ping from when it
arrives, so after a network outage a run's time can look shorter or longer
than it was. With log capture on, a report goes out without its log lines when
a firewall on the way refuses them (answer 403), or when more than 1,000 pings
already wait.

After a restart the agent reads from Downbeat which runs it has heard of, and
reports what is missing:

- of the runs that ended while the agent was down, the latest one of each
  CronJob, if it ended within the last 24 hours; older ones are left out,
- after that, the start of a run still in progress.

When the agent is told to stop, it first sends the pings that still wait, for
a few seconds at most.

Run one agent per cluster (the chart does): two would report every run twice.

## Development

```sh
go test -race ./...                    # unit tests, with a fake cluster and a fake Downbeat
go run ./cmd/downbeat-agent            # outside a cluster: uses KUBECONFIG; set DOWNBEAT_* (see internal/agent/config.go)
```

`e2e/run.sh` installs the chart into a throwaway cluster, runs the CronJobs
in `e2e/cronjobs.yaml` and checks what arrives in Downbeat through its API.
CI runs it in k3s against `e2e/fakedownbeat`, an in-memory stand-in for the
Downbeat API; Downbeat's own CI runs it against the real app.

Releases: raise `version` and `appVersion` in
`charts/downbeat-agent/Chart.yaml` and merge to main. The release workflow
publishes the image `ghcr.io/downbeat-hq/agent:X.Y.Z` and the chart for a
version it has not published yet; every push to main also updates the
`:edge` image.

## License

Apache License 2.0. See [LICENSE](LICENSE).
