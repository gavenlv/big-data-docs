$env:KUBECONFIG = "$env:USERPROFILE\.kube\config"
kubectl config use-context docker-desktop
kubectl get nodes
