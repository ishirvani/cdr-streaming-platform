# Kubernetes lab — Member 04

Stateless API v2 deployment in namespace cdr-member04; not a deployment of the whole data platform.

## Artifacts

[Namespace](member04/namespace.json), [Deployment](member04/deployment.json), [Service](member04/service.json), [NetworkPolicy](member04/networkpolicy.json). The deployment uses two replicas, local imagePullPolicy Never, ClusterIP port 8080, a mounted reader secret and an environment-specific ClickHouse proxy endpoint. Adapt image availability, network and credentials to the target lab before applying. Do not apply unchanged manifests to an unrelated or shared cluster.

## Non-mutating checks

```bash
kubectl config current-context
kubectl -n cdr-member04 get deploy,pods,svc,networkpolicy -o wide
kubectl -n cdr-member04 rollout status deployment/cdr-api-v2
kubectl -n cdr-member04 rollout history deployment/cdr-api-v2
kubectl -n cdr-member04 port-forward svc/cdr-api-v2 18085:8080
```

In a second terminal: curl http://127.0.0.1:18085/api/v2/health . Use an unused local port. Secret cdr-clickhouse-reader must be provisioned securely outside Git; do not print secret contents. /health is liveness; /api/v2/health is readiness.

## Recorded lab evidence

Two replicas on one node; self-heal about 11 s and rollback about 25 s reported in operational evidence. Nonroot UID/GID 10001, dropped capabilities, read-only root filesystem, RuntimeDefault seccomp, no automatic service-account token. Egress policy must be validated on the actual CNI. Pod deletion, rollout and rollback drills require a disposable or explicitly authorized lab.

Two replicas on one node are not node-level HA. Image build/distribution, automated CD, multi-node resilience and production security acceptance remain open. See [API](../api/README.md) and [CI](../ci/README.md).
