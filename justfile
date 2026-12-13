set shell := ["bash", "-euo", "pipefail", "-c"]

image_repo := "ghcr.io/nervix-io/nervix-k8s-operator"
image_tag := image_repo + ":latest"

fmt:
    cargo fmt

fmt-check:
    cargo fmt --check

lint:
    cargo clippy --all-features --all-targets -- -D warnings

audit:
    cargo audit

test:
    cargo test --all-features --all-targets

validate: fmt lint audit test helm-lint helm-template

validate-ci: fmt-check lint audit test helm-lint helm-template

helm-lint:
    helm lint charts/nervix-k8s-operator

helm-template:
    helm template nervix-k8s-operator charts/nervix-k8s-operator --namespace nervix-system

docker-build tag=image_tag platform="linux/amd64" push="false":
    #!/usr/bin/env bash
    set -euo pipefail
    normalized_platform="{{ platform }}"
    if [[ "${normalized_platform}" == "linux/aarch64" ]]; then
        normalized_platform="linux/arm64"
    fi
    output_flag="--load"
    if [[ "{{ push }}" == "true" ]]; then
        output_flag="--push"
    fi
    tag_flags=()
    for image_tag in {{ tag }}; do
        tag_flags+=("-t" "${image_tag}")
    done
    revision="$(git rev-parse HEAD)"
    docker buildx build \
        --progress=plain \
        --platform "${normalized_platform}" \
        --label "org.opencontainers.image.revision=${revision}" \
        "${tag_flags[@]}" \
        "${output_flag}" \
        .

docker-build-local tag=image_tag:
    docker build -t "{{ tag }}" .

docker-pull tag=image_tag:
    docker pull "{{ tag }}"

minikube-start profile="nervix-operator-test" kubernetes_version="v1.34.0":
    minikube start -p "{{ profile }}" --driver=docker --kubernetes-version="{{ kubernetes_version }}"

minikube-load-operator profile="nervix-operator-test" tag=image_tag:
    minikube -p "{{ profile }}" image load "{{ tag }}"

minikube-deploy profile="nervix-operator-test" tag=image_tag:
    #!/usr/bin/env bash
    set -euo pipefail
    image="{{ tag }}"
    repository="${image%:*}"
    tag="${image##*:}"
    helm --kube-context "{{ profile }}" upgrade --install nervix-k8s-operator charts/nervix-k8s-operator \
        --namespace nervix-system \
        --create-namespace \
        --set image.repository="${repository}" \
        --set image.tag="${tag}"
    kubectl --context "{{ profile }}" -n nervix-system rollout status deployment/nervix-k8s-operator --timeout=180s

minikube-create-cluster profile="nervix-operator-test" manifest="examples/nervix-cluster.yaml":
    #!/usr/bin/env bash
    set -euo pipefail
    kubectl --context "{{ profile }}" apply -f "{{ manifest }}"
    deadline=$((SECONDS + 120))
    until kubectl --context "{{ profile }}" -n nervix get statefulset/nervix >/dev/null 2>&1; do
        if (( SECONDS >= deadline )); then
            echo "operator did not create statefulset/nervix before timeout" >&2
            kubectl --context "{{ profile }}" -n nervix-system logs deployment/nervix-k8s-operator --tail=200 || true
            exit 1
        fi
        sleep 2
    done
    deadline=$((SECONDS + 300))
    until [[ "$(kubectl --context "{{ profile }}" -n nervix get nervixcluster/nervix -o jsonpath='{.status.initializationPhase}')" == "initialized" \
        && "$(kubectl --context "{{ profile }}" -n nervix get statefulset/nervix -o jsonpath='{.spec.replicas}')" == "3" ]]; do
        if (( SECONDS >= deadline )); then
            echo "Nervix initialization did not complete before timeout" >&2
            kubectl --context "{{ profile }}" -n nervix get nervixcluster/nervix -o yaml || true
            kubectl --context "{{ profile }}" -n nervix get statefulset/nervix -o yaml || true
            exit 1
        fi
        sleep 2
    done
    kubectl --context "{{ profile }}" -n nervix rollout status statefulset/nervix --timeout=300s
    kubectl --context "{{ profile }}" -n nervix get nervixcluster nervix -o wide

minikube-cli-check profile="nervix-operator-test" cli_bin="nervix-cli" password="nervix-development-password":
    #!/usr/bin/env bash
    set -euo pipefail
    server="http://$(minikube -p "{{ profile }}" ip):31390"
    deadline=$((SECONDS + 120))
    until "{{ cli_bin }}" --server "${server}" --password "{{ password }}" --command "SHOW CLUSTER STATUS;"; do
        if (( SECONDS >= deadline )); then
            echo "nervix-cli could not connect to ${server}" >&2
            exit 1
        fi
        sleep 5
    done

# Create the cluster, stopping the operator and recreating pod 0 once it has created the Nervix
# cluster, before the operator resumes the initialization.
minikube-create-cluster-interrupted profile="nervix-operator-test" manifest="examples/nervix-cluster.yaml":
    scripts/minikube-lifecycle.sh initialize-interrupted "{{ profile }}" "{{ manifest }}"

# Restart, recreate, roll and scale the initialized cluster's pods, and change its requested
# parameters, checking that every pod starts and the cluster keeps its committed parameters.
minikube-lifecycle-check profile="nervix-operator-test" cli_bin="nervix-cli" password="nervix-development-password":
    scripts/minikube-lifecycle.sh restarts "{{ profile }}" "{{ cli_bin }}" "{{ password }}"

minikube-test profile="nervix-operator-test" tag=image_tag cli_bin="nervix-cli":
    just minikube-start "{{ profile }}"
    just docker-pull "{{ tag }}"
    just minikube-load-operator "{{ profile }}" "{{ tag }}"
    just minikube-deploy "{{ profile }}" "{{ tag }}"
    just minikube-create-cluster-interrupted "{{ profile }}"
    just minikube-cli-check "{{ profile }}" "{{ cli_bin }}"
    just minikube-lifecycle-check "{{ profile }}" "{{ cli_bin }}"
