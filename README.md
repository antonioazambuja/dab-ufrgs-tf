# dab-ufrgs-tf

eksctl create cluster -f eks/cluster.yaml
aws eks create-addon --cluster-name dab-ufrgs-tf --addon-name vpc-cni --addon-version v1.23.3-eksbuild.3
curl -o iam_policy.json https://raw.githubusercontent.com/kubernetes-sigs/aws-load-balancer-controller/v3.6.3/docs/install/iam_policy.json
aws iam create-policy \                                                                                                                   
    --policy-name AWSLoadBalancerControllerIAMPolicy \
    --policy-document file://iam_policy.json
eksctl create podidentityassociation \                                                                                                    
    --cluster dab-ufrgs-tf \                          
    --namespace kube-system \               
    --service-account-name aws-load-balancer-controller \
    --permission-policy-arns arn:aws:iam::743625559892:policy/AWSLoadBalancerControllerIAMPolicy \
    --role-name AmazonEKSLoadBalancerControllerRole \
    --create-service-account \
    --region us-east-1
helm install aws-load-balancer-controller eks/aws-load-balancer-controller \                                                              
  -n kube-system \                                    
  --set clusterName=dab-ufrgs-tf \          
  --set serviceAccount.create=false \                    
  --set serviceAccount.name=aws-load-balancer-controller \
  --set vpcId=vpc-0cfacf5da4d114f3d \
  --version 3.6.3
curl -O https://raw.githubusercontent.com/aws/eks-charts/master/stable/aws-load-balancer-controller/crds/crds.yaml                        
kubectl apply -f crds.yaml
keadm init --advertise-address="34.205.226.134,52.206.40.105,54.147.230.51" --kubeedge-version=v1.23.1 --kube-config=$HOME/.kube/config

# rasp

#try 3 ips. The ip should be equal to node subnet az
sudo keadm join --cloudcore-ipport=34.205.226.134:10000 --token=1de43f21c8656f0f9fc8079aef958f663165dbd47924d963eb1c61cfe3aa26be.eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJleHAiOjE3OTcyMjg0ODZ9.VV_budPV7I2pCSqrJZh1iMoQHaGJ3PT491U30M12rUc --kubeedge-version=v1.23.1 --remote-runtime-endpoint=unix:///run/containerd/containerd.sock

k get nodes -o wide