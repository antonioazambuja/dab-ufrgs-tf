# dab-ufrgs-tf

Edge streaming lab: a Kubernetes cluster on AWS (kOps) extended to Raspberry Pi edge nodes with **KubeEdge**, connected over **Tailscale**, with service-to-service traffic between cloud and edge handled by **EdgeMesh**. A **Strimzi Kafka** broker runs in the cloud, a **Flink** job on the edge consumes and filters its events, and a **k6** load test produces them.

```
                AWS us-east-1  (VPC 172.20.0.0/16, private subnets)                      Home LAN (192.168.0.0/16)
 ┌──────────────────────────────────────────────────────────────────────┐          ┌────────────────────────────┐
 │ kOps cluster  kops.antonioazambuja.dev  (k8s 1.32, Calico)           │          │ Raspberry Pi (arm64)        │
 │                                                                      │          │                            │
 │  3x control plane (m5.large)    3x nodes (t3.xlarge)                 │          │  edgecore (KubeEdge v1.23.1)│
 │  ├─ CloudCore  :10000-10004     ├─ Strimzi Kafka  (ns kafka)         │ Tailscale│  edgemesh-agent             │
 │  ├─ EdgeMesh agents (relays)    ├─ kafka-ui                          │◄────────►│  Flink JobManager+TaskMgr   │
 │  └─ ...                         └─ k6 initializer                    │  subnet  │  k6 runner (load test)      │
 │                                                                      │  routes  │                            │
 │  EC2 "tailscale" subnet router ──── route 192.168.0.0/16 ────────────┼──────────┤                            │
 └──────────────────────────────────────────────────────────────────────┘          └────────────────────────────┘
```

Data flow: k6 (edge) → `my-cluster-kafka-bootstrap.kafka:9092` (cloud, through EdgeMesh) → topic `my-topic` → Flink `KafkaFilterJob` (edge) drops empty messages and `"Hey World!"` events and prints the rest.

## Repository layout

| Path | What it is |
|---|---|
| `Makefile` | All automation (`make help` lists documented targets) |
| `kops/kops.antonioazambuja.dev.yaml` | kOps Cluster + 6 InstanceGroups (private topology, no DNS) |
| `kafka/` | Strimzi `Kafka` + `KafkaNodePool` (KRaft, 1 broker), topic, EdgeMesh-friendly services, kafka-ui |
| `src/`, `pom.xml`, `Dockerfile` | Flink 1.19 job (Java 11) and its arm64 image |
| `flink/standalone.yaml` | Flink standalone application cluster pinned to edge nodes (hostNetwork) |
| `flink/load-test/` | k6 `TestRun` producing to Kafka (needs the k6 operator) |
| `busybox/` | Cloud/edge DaemonSets + Services to test EdgeMesh connectivity |

## Prerequisites

**Workstation**

- AWS CLI v2 with credentials for the target account, region `us-east-1`
- `kops` (version supporting Kubernetes 1.32), `kubectl`, `helm` 3, `jq`, `openssl`
- `keadm` **v1.23.1** (for `keadm init` / `keadm gettoken`)
- JDK 11 + Maven, Docker with `buildx` able to build `linux/arm64` (QEMU/binfmt), logged in to Docker Hub
- SSH access to the edge nodes (user with passwordless `sudo`)

**AWS**

- S3 bucket for kOps state: `s3://kops-dab-tf` (versioning recommended)
- An EC2 instance tagged `Name=tailscale` in a **public (utility) subnet of the kOps VPC** — created after the cluster exists (step 2)

**Edge nodes (Raspberry Pi)**

- 64-bit OS (arm64), containerd running at `/run/containerd/containerd.sock`
- Memory cgroups enabled (on Raspberry Pi OS add `cgroup_enable=memory cgroup_memory=1` to `/boot/firmware/cmdline.txt` and reboot)
- containerd cgroup driver matching edgecore's `cgroupDriver`
- `keadm` v1.23.1 (arm64) and Tailscale installed

> If you fork this repo, change `KOPS_STATE_STORE`, `NAME`/`CLUSTER_NAME`, the Docker image (`ablackout3/kafka-filter-job`) and the AMI/instance types to your own.

## Setup

`make start-lab` runs steps 1, 3, 4, 5, 7 and 8 in sequence. Steps 2 and 6 are manual, so the first time it is easier to go one step at a time.

### 1. Create the kOps cluster

```bash
make kops-create-cluster
make kops-export-kubeconfig
```

Creates the cluster from `kops/`, waits for validation (up to 15 min), and patches `calico-node`, `kube-proxy` and `coredns-autoscaler` so they never schedule on nodes labelled `node-role.kubernetes.io/edge` (edge nodes use KubeEdge/EdgeMesh instead).

> `kops validate` needs admin credentials. If it fails with *Unauthorized*, run `make kops-export-kubeconfig` and re-run `kops validate cluster --wait 15m`, or add `--admin` to `kops update cluster`.

### 2. Tailscale subnet router (cloud ⇄ home LAN)

On the EC2 instance tagged `Name=tailscale` (inside the kOps VPC):

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo systemctl enable --now tailscaled
sudo tailscale up --advertise-routes=172.20.0.0/16 --accept-routes
echo "net.ipv4.ip_forward = 1" | sudo tee /etc/sysctl.d/99-ip-forward.conf
sudo sysctl --system
sudo iptables -t nat -A POSTROUTING -o tailscale0 -j MASQUERADE
sudo iptables -A FORWARD -i eth0 -o tailscale0 -j ACCEPT
sudo iptables -A FORWARD -i tailscale0 -o eth0 -m state --state RELATED,ESTABLISHED -j ACCEPT
sudo apt update && sudo apt install -y iptables-persistent
sudo netfilter-persistent save && sudo systemctl enable netfilter-persistent
```

From the workstation, disable source/destination check on that instance (required to route traffic through it):

```bash
aws ec2 modify-instance-attribute --instance-id <TAILSCALE_INSTANCE_ID> --no-source-dest-check
```

On each Raspberry Pi:

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up --accept-routes --advertise-routes=<YOUR_LAN_CIDR>   # e.g. 192.168.1.0/24
```

Approve both subnet routes (`172.20.0.0/16` and your LAN CIDR) in the Tailscale admin console. Then point the kOps private route tables at the Tailscale instance:

```bash
make tailscale-vpc-attach        # route 192.168.0.0/16 -> Tailscale ENI on private-us-east-1* route tables
```

Open the kOps security groups for the edge traffic (prefer your LAN CIDR and `100.64.0.0/10` over `0.0.0.0/0`):

| Port(s) | Used by |
|---|---|
| 10000–10004/TCP | CloudCore (websocket, certs, stream, …) |
| 20006/TCP | EdgeMesh tunnel (relay) |

Check from a Pi: `nc -vz <CLOUD_NODE_PRIVATE_IP> 10000`.

### 3. KubeEdge CloudCore

```bash
make kube-edge-cloud-setup
```

Runs `keadm init` (v1.23.1) advertising **all cluster private IPs**, with `dynamicController` enabled (required by EdgeMesh/metaServer), then prints a join token. Tokens expire after 24 h; get a new one with:

```bash
keadm gettoken --kube-config $HOME/.kube/config
```

### 4. EdgeMesh

```bash
make install-edge-mesh
```

Labels the `kubernetes` Service so EdgeMesh skips it, discovers the worker nodes (`Name=nodes*`) and installs the EdgeMesh Helm chart with each worker as a relay node (`nodeName` = instance ID, `advertiseAddress` = private IP) and a random PSK.

> Each run generates a new PSK, which restarts every EdgeMesh agent.

### 5. Kafka (Strimzi)

```bash
make install-kafka
kubectl -n kafka wait kafka/my-cluster --for=condition=Ready --timeout=10m
```

Installs the Strimzi operator 1.4.0 into `kafka` and applies `kafka/`: one KRaft broker+controller (5 Gi PVC), topic `my-topic`, kafka-ui, and `my-cluster-kafka-0-edgemesh`, the address the broker advertises so edge clients can reach it through EdgeMesh.

kafka-ui: `kubectl -n kafka port-forward svc/kafka-ui 8080:8080` → http://localhost:8080

### 6. Join the edge nodes

Get the CloudCore address and a token on the workstation:

```bash
keadm gettoken --kube-config $HOME/.kube/config
kubectl get po -n kubeedge -l kubeedge=cloudcore -o jsonpath='{.items[0].status.hostIP}'
```

On each Pi (use the **private** IP returned above — it is reachable through Tailscale):

```bash
sudo keadm join \
  --cloudcore-ipport=<CLOUDCORE_PRIVATE_IP>:10000 \
  --token=<TOKEN> \
  --kubeedge-version=v1.23.1 \
  --remote-runtime-endpoint=unix:///run/containerd/containerd.sock
```

Then enable metaServer and point edge pods at EdgeMesh DNS (`169.254.96.16`, `cluster.local`) in `/etc/kubeedge/config/edgecore.yaml` on every edge node, over SSH:

```bash
make edgecore-config EDGE_HOSTS="192.168.1.50 192.168.1.51" SSH_USER=pi
```

> The `EDGECORE_AWK` program is in the Makefile; the `edgecore-config` target (SSH loop) must be added next to it if it is not there yet.

Verify:

```bash
kubectl get nodes -o wide -l node-role.kubernetes.io/edge
kubectl -n kubeedge get pods -o wide        # edgemesh-agent running on the edge nodes too
```

### 7. Flink job (edge)

```bash
kubectl create namespace flink --dry-run=client -o yaml | kubectl apply -f -
make install-flink
```

Builds the shaded jar with Maven, builds and pushes the `linux/arm64` image `ablackout3/kafka-filter-job:1.0.5`, and applies `flink/standalone.yaml`: JobManager (`standalone-job`) and one TaskManager on the edge, both with `hostNetwork`, checkpoints in `/var/lib/flink` on the node.

```bash
kubectl -n flink logs deploy/flink-taskmanager -f     # filtered events are printed here
```

> The config uses `127.0.0.1` for the JobManager RPC address, so the JobManager and TaskManager must land on the **same** edge node. With more than one Pi, pin both to one node (`nodeSelector: kubernetes.io/hostname: <pi>`).

### 8. Load test (k6)

Requires the [k6 operator](https://github.com/grafana/k6-operator) (provides the `TestRun` CRD):

```bash
helm repo add grafana https://grafana.github.io/helm-charts
helm upgrade --install k6-operator grafana/k6-operator -n k6-operator-system --create-namespace
make run-producer
```

5 VUs produce two messages per iteration for 10 minutes; Flink should print only the `"Hello World!"` ones.

## Connectivity test (optional)

```bash
kubectl apply -f busybox/
kubectl exec ds/busybox-edge -- nslookup cloud-test-svc.default.svc.cluster.local
kubectl exec ds/busybox-cloud -- nslookup edge-test-svc.default.svc.cluster.local
```

## Teardown

```bash
kubectl delete -f flink/ -f flink/load-test/ --ignore-not-found
make kops-delete-cluster
```

On each Pi: `sudo keadm reset`. Delete the Tailscale EC2 instance and remove its subnet routes in the Tailscale admin console.

## Troubleshooting

| Symptom | Check |
|---|---|
| `keadm join` times out | `nc -vz <cloudcore-ip> 10000` and `10002` from the Pi; Tailscale routes approved; SGs open; token not expired; `sudo journalctl -u edgecore -n 100` |
| Edge pods can't resolve `*.svc.cluster.local` | `clusterDNS: 169.254.96.16` in edgecore.yaml, `metaServer.enable: true`, edgemesh-agent running on that node |
| Flink can't reach Kafka | broker advertises `my-cluster-kafka-0-edgemesh.kafka.svc.cluster.local:9092`; test with busybox-edge `nc -vz` |
| Calico/kube-proxy pods failing on edge | re-run the DaemonSet affinity patches from `kops-create-cluster` |