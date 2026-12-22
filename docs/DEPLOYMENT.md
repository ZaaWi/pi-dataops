# DataOps deployment

The Deployment serves the portal and read-only API on port 8081 behind Traefik. It serves the authenticated operations API on port 8080 through the `dataops-internal` Service for LabOps. Use an image built with the operations listener when applying these manifests. The container loads packaged contracts from `/app/contracts` and imports `dataops-secrets` for credentials. Supply the [runtime environment](../README.md#runtime-configuration) in the workload, including the bootstrap query timeout and history limit. Set `DATAOPS_OPS_TOKEN` in the Secret to enable authenticated operations. Mount a writable persistent volume and set distinct `DATAOPS_CONFIG_PATH` and `DATAOPS_SNAPSHOT_PATH` files there to retain settings and results across Pod replacement. The existing `/tmp` volume lasts for the lifetime of the Pod.

## Local verification

Run these commands from the `pi-dataops` checkout.

```sh
kubectl kustomize k8s/
go run ./cmd/dataops
go vet ./...
go test -race -count=1 ./...
docker buildx build --builder dataops-local --platform linux/amd64,linux/arm64 \
  --output type=oci,dest=/tmp/pi-dataops.oci.tar .
```

For the image check, use a Buildx builder named `dataops-local` with OCI export and support for running both target architectures. A `docker-container` builder can export OCI. The Alpine runtime stage runs `apk` on each target platform.

The application Kustomization renders the Deployment, ClusterIP Service, HTTP Ingress, and two NetworkPolicies in `dataops`. The platform namespace and the example Secret are separate from this render.

## Operator rollout checklist

1. Publish the reviewed image for `linux/amd64` and `linux/arm64` to the approved registry. Set the image in [deployment.yaml](../k8s/deployment.yaml) to the published image index digest. Update the pinned digest when rolling out a new build.
2. In `pi-cluster`, copy [namespace.yaml](../k8s/namespace.yaml) to `namespaces/dataops.yaml` and add `- dataops.yaml` to `namespaces/kustomization.yaml`. Sync `namespace-baselines` first. The namespace enforces Restricted Pod Security and carries `zaawi.github.io/db-access: "true"`, which matches the existing `postgres-access` policy on TCP 5432. [Kubernetes Pod Security Admission](https://kubernetes.io/docs/concepts/security/pod-security-admission/)
3. Coordinate the password change with any existing consumers of `dataops_ops_ro`. On the shared PostgreSQL instance, open an interactive administrative `psql` session using the existing secure admin connection. For an existing password-authenticated role, enter the new password twice at the prompt.

   ```text
   \password dataops_ops_ro
   ```

   If the role or its approved views still need provisioning, use the [PostgreSQL bootstrap procedure](ARCHITECTURE.md#postgresql-boundary) with `dataops_password_login=on` in an interactive terminal. A role intentionally provisioned for external authentication needs a separate operator decision before switching to password login. Verify that the rotated role can connect to the five approved databases and select the approved views. Use the established PostgreSQL TLS settings and put the rotated password only in the operator's secret store and DSNs.
4. From the workspace containing `pi-cluster-vault`, use the target cluster's authenticated context to fetch the active public sealing certificate. Then seal the five DSNs for the exact identity `dataops/dataops-secrets` with strict scope. Each DSN uses `dataops_ops_ro` at `postgres.database.svc.cluster.local:5432`, the database named in the prompt, and the rotated password. Use percent-encoding for special characters in a URI DSN. The following Bash commands keep the DSNs out of command-line arguments, shell history, and on-disk plaintext. [Sealed Secrets scopes](https://github.com/bitnami/sealed-secrets#scopes)

   ```bash
   (
     set -euo pipefail
     umask 077
     vault=pi-cluster-vault
     mkdir -p "$vault/dataops"
     cert=$(mktemp)
     sealed=$(mktemp "$vault/dataops/.dataops-secrets.XXXXXX")
     trap 'rm -f "$cert" "$sealed"' EXIT
     kubectl get --raw /api/v1/namespaces/kube-system/services/http:sealed-secrets-controller:/proxy/v1/cert.pem > "$cert"
     python3 - <<'PY' | kubeseal --cert "$cert" --scope strict --format yaml > "$sealed"
   import getpass
   import json
   import warnings

   warnings.simplefilter("error", getpass.GetPassWarning)
   databases = ("pi_mix", "home_keep", "appdb", "ai_control", "litellm")
   data = {}
   for database in databases:
       dsn = getpass.getpass(f"{database} DSN: ")
       if not dsn.strip():
           raise SystemExit(f"A DSN is required for {database}")
       data[f"DATAOPS_PG_DSN_{database.upper()}"] = dsn
   print(json.dumps({
       "apiVersion": "v1",
       "kind": "Secret",
       "metadata": {"name": "dataops-secrets", "namespace": "dataops"},
       "type": "Opaque",
       "stringData": data,
   }))
   PY
     mv "$sealed" "$vault/dataops/dataops-secrets-sealed.yaml"
   )
   ```

5. Add `- dataops/dataops-secrets-sealed.yaml` to `pi-cluster-vault/kustomization.yaml`. In `pi-cluster/argocd/apps/platform-project.yaml`, add destination `https://kubernetes.default.svc` with namespace `dataops`. Review that the vault render contains a `SealedSecret` for the expected identity. Sync the vault entry and wait for the controller to create `dataops-secrets` before syncing the workload.
6. In `pi-cluster/argocd/apps/apps-project.yaml`, add `https://github.com/ZaaWi/pi-dataops.git` to `spec.sourceRepos` and add destination `https://kubernetes.default.svc` with namespace `dataops`. That URL follows the sibling repository naming convention. Confirm it matches the repository published for DataOps and configure Argo CD repository access if needed. Add this element to `spec.generators[0].list.elements` in `pi-cluster/argocd/apps/app-repos.yaml`.

   ```yaml
   - name: dataops
     repoURL: https://github.com/ZaaWi/pi-dataops.git
   ```

   The element name gives the Application the `dataops` destination namespace. The shared template selects project `apps`, revision `main`, and path `k8s`. Keep `automated.enabled: false`, `prune: false`, and `selfHeal: false`. Preview the generated Application, then manually sync without pruning.
7. Confirm that the single Pod is Ready on `vaio-server`, that `/healthz`, `/readyz`, and `/api/v1/catalog` return HTTP 200, and that `http://dataops.pi/#/catalog` renders through Traefik's `web` entrypoint. After the first scheduled run, check `/api/v1/config` for the last run time and `/api/v1/pipelines/runs` for its status. The LAN DNS wildcard for `.pi` routes the hostname to the ingress address.

## Connector policy

DataOps egress allows the PostgreSQL and Prometheus pods, CoreDNS, and TCP 8080 on the approved HTTP peers below. Standard NetworkPolicy matches pods and ports. The connector code selects the specific GET paths. When wiring connectors, verify the receiving policies permit the `dataops` namespace and `app.kubernetes.io/name: dataops` pod on the listed target port, and grant that peer in each owning repository where required. [Kubernetes NetworkPolicy](https://kubernetes.io/docs/concepts/services-networking/network-policies/)

| Peer | GET path |
| --- | --- |
| `api-server.pi-mix.svc.cluster.local:8080` | `/api/internal/rollup-health` |
| `labops.backops.svc.cluster.local:8080` | `/api/status/summary` |
| `home-keep.dimora.svc.cluster.local:8080` | `/api/alerts` |
| `ai-control.llm-router.svc.cluster.local:8080` | `/v1/runs?summary=true` |
