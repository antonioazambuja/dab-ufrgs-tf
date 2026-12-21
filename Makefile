AWS_REGION = us-east-1
AWS_ACCOUNT_ID = 743625559892
EKS_CLUSTER_NAME = dab-tf
CLUSTER_NAME = kops.antonioazambuja.dev
EDGECORE_CONFIG         ?= /etc/kubeedge/config/edgecore.yaml
EDGEMESH_CLUSTER_DNS    ?= 169.254.96.16
EDGEMESH_CLUSTER_DOMAIN ?= cluster.local
RESTART_EDGECORE        ?= true

# KOPS Environment variables for management
export KOPS_STATE_STORE=s3://kops-dab-tf
export NAME=kops.antonioazambuja.dev
export AWS_PAGER=""

help:                            ## Show help of target details
	@fgrep -h "##" $(MAKEFILE_LIST) | fgrep -v fgrep | sed -e 's/\\$$//' | sed -e 's/##//'

# awk program: sets metaServer.enable=true and rewrites clusterDNS/clusterDomain
# under tailoredKubeletConfig, keeping the file's own indentation. ($$ = literal $ for make)
define EDGECORE_AWK
function ind(s) { match(s, /^ */); return RLENGTH }
function emit(n,  p) { p = sprintf("%" n "s", ""); print p "clusterDNS:"; print p "- " dns; print p "clusterDomain: " domain; done = 1 }
BEGIN { ms = -1; tk = -1; c = -1; skip = 0; done = 0 }
{
  i = ind($$0)
  if ($$0 ~ /^[ \t]*(#.*)?$$/) { if (!skip) print; next }
  if (skip) { if (i > c || (i == c && $$0 ~ /^ *- /)) next; skip = 0 }
  if (ms >= 0 && i <= ms) ms = -1
  if (tk >= 0 && i <= tk) { if (!done) emit(tk + 2); tk = -1 }
  if (ms >= 0) {
    if (msc < 0) msc = i
    if (i == msc && $$0 ~ /^ *enable:/) sub(/enable:.*/, "enable: true")
    print; next
  }
  if (tk >= 0) {
    if (c < 0) { c = i; emit(c) }
    if (i == c && $$0 ~ /^ *clusterDomain:/) next
    if (i == c && $$0 ~ /^ *clusterDNS:/) { skip = 1; next }
    print; next
  }
  if ($$0 ~ /^ *metaServer:[ \t]*$$/) { ms = i; msc = -1 }
  if ($$0 ~ /^ *tailoredKubeletConfig:[ \t]*$$/) { tk = i; c = -1 }
  print
}
END { if (tk >= 0 && !done) emit(tk + 2) }
endef
export EDGECORE_AWK

.PHONY: kube-edge-edge-setup
kube-edge-edge-setup:            ## Get infos for KubeEdge Edge Setup
	$(eval KUBEEDGE_TOKEN := $(shell keadm gettoken --kube-config $(HOME)/.kube/config))
	$(eval CLOUDCORE_IP := $(shell kubectl get po -n kubeedge -l kubeedge=cloudcore -o json | jq -r '.items[0].status.hostIP'))
# 	enable dynamicController, dns, and metaServer

kops-create-cluster:
	kops create -f kops/$(NAME).yaml
	kops update cluster $(NAME) --yes
	kops validate cluster --wait 15m
	kops rolling-update cluster $(NAME) --yes
	kubectl -n kube-system patch daemonset calico-node --type='json' -p='[{"op": "add", "path": "/spec/template/spec/affinity", "value": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "node-role.kubernetes.io/edge", "operator": "DoesNotExist"}]}]}}}}]'
	kubectl -n kube-system patch daemonset kube-proxy --type='json' -p='[{"op": "add", "path": "/spec/template/spec/affinity", "value": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "node-role.kubernetes.io/edge", "operator": "DoesNotExist"}]}]}}}}]'
	kubectl -n kube-system patch deploy coredns-autoscaler --type='json' -p='[{"op": "add", "path": "/spec/template/spec/affinity", "value": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "node-role.kubernetes.io/edge", "operator": "DoesNotExist"}]}]}}}}]'

kops-export-kubeconfig:
	kops export kubeconfig $(NAME) --admin

kops-delete-cluster:
	kops delete cluster --name $(NAME) --yes

tailscale-vpc-attach:
	$(eval TAILSCALE_AWS_ENI := $(shell aws ec2 describe-instances \
		--filters "Name=tag:Name,Values=tailscale" "Name=instance-state-name,Values=running" \
		--query "Reservations[].Instances[].NetworkInterfaces[].NetworkInterfaceId" \
		--output text))
	$(eval KOPS_AWS_ROUTE_TABLE_IDS := $(shell aws ec2 describe-route-tables \
		--filters "Name=tag:KubernetesCluster,Values=kops.antonioazambuja.dev" \
		          "Name=tag:Name,Values=private-us-east-1*.kops.antonioazambuja.dev" \
		--query "RouteTables[].RouteTableId" \
		--output text))
	
	for item in $(KOPS_AWS_ROUTE_TABLE_IDS); do \
		echo "Attaching Tailscale AWS gateway to KOPS AWS Route Table: $$item"; \
		aws ec2 create-route \
			--route-table-id "$$item" \
			--destination-cidr-block 192.168.0.0/16 \
			--network-interface-id "$(TAILSCALE_AWS_ENI)" ; \
	done
	# allow 0.0.0.0/0 on kops sgs

install-cluster-deps:            ## Install Cluster Dependencies
	$(MAKE) aws-load-balancer-controller-install

kube-edge-cloud-setup:            ## KubeEdge Cloud Setup
	$(eval KUBEEDGE_CLOUD_IPS := $(shell aws ec2 describe-instances --filters "Name=tag:KubernetesCluster,Values=kops.antonioazambuja.dev" --query "join(',', Reservations[].Instances[].PrivateIpAddress | [?@ != null])" --output text))
	echo "K8s cloud nodes IPs: $(KUBEEDGE_CLOUD_IPS)"
	keadm init \
		--advertise-address=$(KUBEEDGE_CLOUD_IPS) \
		--kubeedge-version=v1.23.1 \
		--set cloudCore.modules.dynamicController.enable=true \
		--kube-config=$(HOME)/.kube/config
# 	Allow SGs kubeedge ports
	sleep 10s
	keadm gettoken --kube-config $(HOME)/.kube/config

install-edge-mesh:
	kubectl label services kubernetes service.edgemesh.kubeedge.io/service-proxy-name="" --overwrite
	$(eval EDGEMESH_PSK := $(shell openssl rand -base64 32))
	$(eval EDGEMESH_RELAY_SET := $(shell aws ec2 describe-instances \
		--filters "Name=tag:KubernetesCluster,Values=$(CLUSTER_NAME)" "Name=instance-state-name,Values=running" "Name=tag:Name,Values=nodes*" \
		--query 'Reservations[].Instances[] | [?PrivateIpAddress!=`null`].[InstanceId,PrivateIpAddress]' \
		--output text | sort | \
		awk '{ printf "%sagent.relayNodes[%d].nodeName=%s,agent.relayNodes[%d].advertiseAddress={%s}", (NR>1 ? "," : ""), NR-1, $$1, NR-1, $$2 }'))
	@if [ -z "$(EDGEMESH_RELAY_SET)" ]; then echo "No running nodes found for $(CLUSTER_NAME)"; exit 1; fi
	echo "Edge Mesh nodes: $(EDGEMESH_RELAY_SET)"
# all nodes with edgemesh
	helm upgrade --install edgemesh --namespace kubeedge \
		--set "agent.psk=$(EDGEMESH_PSK)" \
		--set "$(EDGEMESH_RELAY_SET)" \
		https://raw.githubusercontent.com/kubeedge/edgemesh/main/build/helm/edgemesh.tgz
# 	add cluster dns

start-lab:            ## Start TF DAB laboratory
	$(MAKE) kops-create-cluster
	$(MAKE) kops-export-kubeconfig
	$(MAKE) tailscale-vpc-attach
# 	$(MAKE) aws-load-balancer-controller-install
	$(MAKE) kube-edge-cloud-setup
	$(MAKE) install-edge-mesh
	$(MAKE) install-kafka
	$(MAKE) install-kafka-edge
	$(MAKE) install-flink

install-kafka:
	helm upgrade --install strimzi-cluster-operator \
		--namespace kafka \
		--create-namespace \
		--version 1.4.0 \
		oci://quay.io/strimzi-helm/strimzi-kafka-operator
	kubectl apply -f kafka/

run-producer:
	kubectl create configmap kafka-producer-script --from-file=flink/load-test/load-test.js
	kubectl apply -f flink/load-test

install-kafka-edge:            ## Kafka broker on the edge node + MirrorMaker 2 (filtered topic only) to the cloud
	$(eval EDGE_NODE_IP := $(or $(EDGE_NODE_IP),$(shell kubectl get nodes -l node-role.kubernetes.io/edge -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')))
	@if [ -z "$(EDGE_NODE_IP)" ]; then echo "No edge node found; join one first or pass EDGE_NODE_IP=<ip>"; exit 1; fi
	echo "Edge broker IP: $(EDGE_NODE_IP)"
	kubectl apply -f kafka-edge/kafka-edge.yaml
	kubectl -n kafka-edge rollout status statefulset/kafka-edge --timeout=10m
	sed "s/EDGE_NODE_IP/$(EDGE_NODE_IP)/" kafka-edge/mirrormaker2.yaml | kubectl apply -f -

install-flink:
	mvn clean package
	jar tf target/kafka-filter-job-1.0-SNAPSHOT.jar | grep KafkaSource
	docker buildx build --no-cache --platform linux/arm64 -t ablackout3/kafka-filter-job:1.0.6 .
	docker push docker.io/ablackout3/kafka-filter-job:1.0.6
	kubectl apply -f flink/

# start-lab-on-cluster:
# 	$(MAKE) 

# curl -fsSL https://tailscale.com/install.sh | sh
# sudo systemctl enable --now tailscaled
# sudo tailscale up --advertise-routes=172.20.0.0/16 --accept-routes
# echo "net.ipv4.ip_forward = 1" | sudo tee /etc/sysctl.d/99-ip-forward.conf
# sudo sysctl --system
# sudo iptables -t nat -A POSTROUTING -o tailscale0 -j MASQUERADE
# sudo iptables -A FORWARD -i eth0 -o tailscale0 -j ACCEPT
# sudo iptables -A FORWARD -i tailscale0 -o eth0 -m state --state RELATED,ESTABLISHED -j ACCEPT
# sudo apt update
# sudo apt install iptables-persistent
# sudo netfilter-persistent save
# sudo systemctl enable netfilter-persistent