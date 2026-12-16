#!/usr/bin/env bash
# Run the Kubernetes tests for one language on the current cluster, against images that it already has.
# Covers the internal backend and the external backend started by hand (manual) or by Sparkling Water (auto),
# with the driver in a pod started by spark-submit (cluster) or inside a running pod (client).
# Reads VERSION, SPARK_VERSION and SPARK_HOME. Usage: kubernetes_tests.sh scala|python|r
set -uo pipefail

language=$1
results="$PWD/test-results/kubernetes"
mkdir -p "$results"
master="k8s://$(kubectl config view --minify -o jsonpath='{.clusters[].cluster.server}')"
export SPARK_LOCAL_HOSTNAME=localhost
app=sparkling-water-app

# The runner has 4 CPUs, so ask for less than one for each pod.
common="spark.kubernetes.executor.request.cores=500m spark.kubernetes.driver.request.cores=500m"
common="$common spark.scheduler.minRegisteredResourcesRatio=1"
external="spark.ext.h2o.backend.cluster.mode=external spark.ext.h2o.external.memory=2G spark.ext.h2o.cloud.timeout=120000"
manual="$external spark.ext.h2o.external.start.mode=manual spark.ext.h2o.cloud.name=root"
manual="$manual spark.ext.h2o.cloud.representative=h2o-service.default.svc.cluster.local:54321"
auto="$external spark.ext.h2o.external.start.mode=auto spark.ext.h2o.external.auto.start.backend=kubernetes"
auto="$auto spark.ext.h2o.external.k8s.namespace=h2o spark.ext.h2o.external.cluster.size=2"
auto="$auto spark.ext.h2o.external.k8s.docker.image=sparkling-water-external-backend:$VERSION"

options() {  # BACKEND
  case "$1" in
    internal) echo "$common" ;;
    manual) echo "$common $manual" ;;
    auto) echo "$common $auto" ;;
  esac
}

clean() {
  kubectl delete pod,service "$app" --ignore-not-found --wait
  kubectl delete statefulset h2o-stateful-set --ignore-not-found --wait
  kubectl delete pod --selector app=h2o-k8s --ignore-not-found --wait
  kubectl delete service h2o-service --ignore-not-found
  kubectl delete namespace h2o --ignore-not-found --wait
}

start_external_backend() {
  kubectl apply -f - <<YAML
apiVersion: v1
kind: Service
metadata:
  name: h2o-service
spec:
  clusterIP: None
  selector:
    app: h2o-k8s
  ports:
  - port: 54321
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: h2o-stateful-set
spec:
  serviceName: h2o-service
  podManagementPolicy: Parallel
  replicas: 2
  selector:
    matchLabels:
      app: h2o-k8s
  template:
    metadata:
      labels:
        app: h2o-k8s
    spec:
      terminationGracePeriodSeconds: 10
      containers:
      - name: h2o-k8s
        image: sparkling-water-external-backend:$VERSION
        imagePullPolicy: Never
        resources:
          requests:
            memory: 2Gi
          limits:
            memory: 2Gi
        ports:
        - containerPort: 54321
        readinessProbe:
          httpGet:
            path: /kubernetes/isLeaderNode
            port: 8081
          initialDelaySeconds: 5
          periodSeconds: 5
          failureThreshold: 1
        env:
        - name: H2O_KUBERNETES_SERVICE_DNS
          value: h2o-service.default.svc.cluster.local
        - name: H2O_NODE_LOOKUP_TIMEOUT
          value: "180"
        - name: H2O_NODE_EXPECTED_COUNT
          value: "2"
        - name: H2O_KUBERNETES_API_PORT
          value: "8081"
YAML
  # Only the leader node becomes ready.
  timeout 300 bash -c "until kubectl get statefulset h2o-stateful-set -o jsonpath='{.status.readyReplicas}' | grep -q 1; do sleep 3; done"
}

driver_service() {
  kubectl apply -f - <<YAML
apiVersion: v1
kind: Service
metadata:
  name: $app
spec:
  clusterIP: None
  selector:
    spark-driver-selector: $app
YAML
}

wait_for_driver() {
  local phase
  for _ in $(seq 180); do
    phase=$(kubectl get pod "$app" -o jsonpath='{.status.phase}' 2> /dev/null)
    case "$phase" in
      Succeeded) return 0 ;;
      Failed) return 1 ;;
    esac
    sleep 5
  done
  echo "The driver is still ${phase:-missing} after 15 minutes"
  return 1
}

submit_args() {  # BACKEND MODE
  local executors=2
  [ "$1" = internal ] && executors=3
  printf '%s\n' --master "$master" --deploy-mode "$2" --name test \
    --conf "spark.kubernetes.container.image=sparkling-water-$language:$VERSION" \
    --conf "spark.kubernetes.driver.pod.name=$app" \
    --conf "spark.driver.host=$app" \
    --conf "spark.executor.instances=$executors"
  for option in $(options "$1"); do printf '%s\n' --conf "$option"; done
  if [ "$language" = scala ]; then
    printf '%s\n' --class ai.h2o.sparkling.KubernetesTest local:///opt/sparkling-water/tests/kubernetesTest.jar
  else
    printf '%s\n' local:///opt/sparkling-water/tests/initTest.py
  fi
}

run_test() {  # BACKEND MODE
  local args
  mapfile -t args < <(submit_args "$1" "$2")
  case "$language:$2" in
    r:*)
      KUBERNETES_MASTER="$master" REGISTRY="" SW_VERSION="$VERSION" EXTRA_OPTIONS="$(options "$1")" \
        timeout 1200 Rscript --default-packages=methods,utils kubernetes/src/r/initTest.R 2>&1 | tee "$log" || return 1
      ! grep -q "ASSERTION ERROR" "$log" && grep -q "Open H2O Flow in browser" <(kubectl logs "$app")
      ;;
    *:cluster)
      timeout 1200 "$SPARK_HOME/bin/spark-submit" "${args[@]}" > "$log" 2>&1
      wait_for_driver
      ;;
    *:client)
      driver_service
      kubectl run "$app" --restart=Never --image-pull-policy=Never --labels "spark-driver-selector=$app" \
        --image "sparkling-water-$language:$VERSION" -- /opt/spark/bin/spark-submit "${args[@]}"
      wait_for_driver
      ;;
  esac
}

# Cluster rights for the driver, and for the pod that starts the external backend.
kubectl create clusterrolebinding default --clusterrole=edit --serviceaccount=default:default \
  --dry-run=client -o yaml | kubectl apply -f -

modes="cluster client"
[ "$language" = r ] && modes=client
failed=0
echo "| $language test | Result | Minutes |" >> "$GITHUB_STEP_SUMMARY"
echo "| --- | --- | --- |" >> "$GITHUB_STEP_SUMMARY"
for backend in internal manual auto; do
  for mode in $modes; do
    name="$backend backend, $mode mode"
    log="$results/$language-$backend-$mode.log"
    echo "::group::$language, $name"
    clean
    [ "$backend" = auto ] && kubectl create namespace h2o
    started=$SECONDS
    result=passed
    if { [ "$backend" != manual ] || start_external_backend; } && run_test "$backend" "$mode"; then
      :
    else
      result=failed
      failed=1
      kubectl get pods --all-namespaces -o wide
      kubectl describe pods
      kubectl get events --sort-by=.lastTimestamp | tail -n 40
      tail -n 100 "$log" 2> /dev/null
    fi
    kubectl logs "$app" > "$results/$language-$backend-$mode-driver.log" 2>&1
    tail -n 60 "$results/$language-$backend-$mode-driver.log"
    echo "::endgroup::"
    [ "$result" = passed ] || echo "::error::$language, $name failed"
    echo "| $name | $result | $(((SECONDS - started + 59) / 60)) |" >> "$GITHUB_STEP_SUMMARY"
  done
done
clean
exit "$failed"
