AWS_REGION = us-east-1
AWS_ACCOUNT_ID = 743625559892
EKS_CLUSTER_NAME = dab-tf
CLUSTER_NAME = kops.antonioazambuja.dev

# KOPS Environment variables for management
export KOPS_STATE_STORE=s3://kops-dab-tf
export NAME=kops.antonioazambuja.dev
export AWS_PAGER=""

help:                            ## Show help of target details
	@fgrep -h "##" $(MAKEFILE_LIST) | fgrep -v fgrep | sed -e 's/\\$$//' | sed -e 's/##//'

kops-create-cluster:
	kops create -f kops/$(NAME).yaml
	kops update cluster $(NAME) --yes
	kops validate cluster --wait 15m
	kops rolling-update cluster $(NAME) --yes
	$(MAKE) kops-export-kubeconfig
	kubectl -n kube-system patch daemonset calico-node --type='json' -p='[{"op": "add", "path": "/spec/template/spec/affinity", "value": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "node-role.kubernetes.io/edge", "operator": "DoesNotExist"}]}]}}}}]'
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
	echo "Sleeping for 10min. Provision the Tailscale EC2 instance now. Check README.md for details..."
	sleep 10m
	$(MAKE) tailscale-vpc-attach
	$(MAKE) kube-edge-cloud-setup
	echo "Sleeping for 10min. Provision the edge node instance now. Check README.md for details..."
	sleep 10m
	$(MAKE) install-kafka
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

install-flink:
	mvn clean package
	jar tf target/kafka-filter-job-1.0-SNAPSHOT.jar | grep KafkaSource
	docker buildx build --no-cache --platform linux/arm64 -t ablackout3/kafka-filter-job:1.0.5 .
	docker push docker.io/ablackout3/kafka-filter-job:1.0.5
	kubectl apply -f flink/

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