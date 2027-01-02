{{/* One Basera daemon: the single-node StatefulSet's pod, or a chunk of a pool. A chunk holds
its pool's secret and nothing else of the cluster's. */}}
{{- define "basera.podSpec" -}}
{{- $chunk := ne .Values.mode "single" }}
{{- $accel := .Values.accelerators }}
{{- if and $accel.enabled (ne .Values.runtime "gvisor") }}
{{- fail "accelerators need runtime: gvisor (devices reach a sandbox only through gVisor's proxy)" }}
{{- end }}
{{- if and $accel.enabled $accel.nvidia.wholeNode (or (not .Values.chunk.daemonSet) (eq .Values.mode "single")) }}
{{- fail "accelerators.nvidia.wholeNode needs chunk.daemonSet: one chunk per node may own its GPUs" }}
{{- end }}
{{- if and $accel.enabled $chunk (kindIs "slice" $accel.nvidia.devices) (not $accel.resources) (not .Values.chunk.daemonSet) }}
{{- fail "accelerators.nvidia.devices as a list names the same GPUs on every chunk: with chunk replicas, give each its own through accelerators.resources (a device plugin), or run one chunk per node (chunk.daemonSet)" }}
{{- end }}
{{- $res := deepCopy (ternary .Values.chunk.resources .Values.resources $chunk) | default dict }}
{{- if and $accel.enabled $accel.resources }}
{{- $_ := set $res "limits" (merge (deepCopy (default dict $res.limits)) $accel.resources) }}
{{- end }}
{{- if and $accel.enabled $accel.claims }}
{{- $claims := list }}
{{- range $accel.claims }}{{ $claims = append $claims (dict "name" .name) }}{{ end }}
{{- $_ := set $res "claims" $claims }}
{{- end }}
{{- if and $chunk .Values.chunk.stateDir (ne .Values.runtime "gvisor") }}
initContainers:
  # A host path is created root's, and the Light daemon runs as 1000: give it its directory.
  - name: state-owner
    image: {{ include "basera.image" . }}
    imagePullPolicy: {{ .Values.image.pullPolicy }}
    {{- if .Values.chunk.daemonSet }}
    command: ["sh", "-c", 'mkdir -p "/state/$CHUNK" && chown 1000:1000 "/state/$CHUNK"']
    {{- else }}
    # Deployment chunks claim a slot under the whole host path, so it is the daemon's.
    command: ["sh", "-c", 'chown 1000:1000 /state']
    {{- end }}
    env:
      {{- if .Values.chunk.daemonSet }}
      - name: NODE_NAME
        valueFrom: {fieldRef: {fieldPath: spec.nodeName}}
      - {name: CHUNK, value: "{{ include "basera.fullname" . }}-chunk-$(NODE_NAME)"}
      {{- else }}
      - name: CHUNK
        valueFrom: {fieldRef: {fieldPath: metadata.name}}
      {{- end }}
    securityContext:
      runAsUser: 0
      runAsGroup: 0
      allowPrivilegeEscalation: false
      capabilities: {drop: [ALL], add: [CHOWN]}
    resources:
      requests: {cpu: 10m, memory: 16Mi}
      limits: {cpu: 100m, memory: 32Mi}
    volumeMounts:
      - {name: data, mountPath: /state}
{{- end }}
containers:
  - name: basera
    image: {{ include "basera.image" . }}
    imagePullPolicy: {{ .Values.image.pullPolicy }}
    # args, not command: the image's entrypoint (tini) stays pid 1 and reaps sandbox orphans.
    args: ["basera", "up", "--tenant", {{ include "basera.ownerTenant" . | quote }}, "--allow-without-cgroup"]
    env:
      - {name: HOME, value: /home/basera}
      {{- if $chunk }}
      - name: POD_IP
        valueFrom: {fieldRef: {fieldPath: status.podIP}}
      {{- if .Values.chunk.daemonSet }}
      # A DaemonSet's chunk is named after its release and node, so a restarted one rejoins as itself.
      - name: NODE_NAME
        valueFrom: {fieldRef: {fieldPath: spec.nodeName}}
      - {name: BASERA_CLUSTER__CHUNK_ID, value: "{{ include "basera.fullname" . }}-chunk-$(NODE_NAME)"}
      {{- else }}
      - name: BASERA_CLUSTER__CHUNK_ID
        valueFrom: {fieldRef: {fieldPath: metadata.name}}
      {{- if .Values.chunk.stateDir }}
      - {name: BASERA_STATE_SLOTS, value: /var/lib/basera-slots}
      {{- end }}
      {{- end }}
      - {name: BASERA_CLUSTER__ENDPOINT, value: "$(POD_IP):{{ .Values.api.port }}"}
      {{- $grace := int .Values.chunk.terminationGracePeriodSeconds }}
      {{- if lt $grace 30 }}{{ fail "chunk.terminationGracePeriodSeconds must be at least 30: calls under way take up to 8 s of it" }}{{ end }}
      # Less the calls under way (8 s) and a margin for the last uploads to be recorded.
      - {name: BASERA_CLUSTER__STOP_BUDGET_SECONDS, value: {{ sub $grace 15 | quote }}}
      # A DaemonSet chunk comes back as itself with its agents; a Deployment one hands them on.
      - {name: BASERA_CLUSTER__RELEASE_ON_STOP, value: {{ not .Values.chunk.daemonSet | quote }}}
      - {name: BASERA_CLUSTER__CAPACITY_DIR, value: /run/basera/capacity}
      - {name: BASERA_CLUSTER__CPU_OVERCOMMIT, value: {{ .Values.cluster.cpuOvercommit | quote }}}
      - {name: BASERA_CLUSTER__DEFAULT_CPU, value: {{ .Values.cluster.defaultCpu | quote }}}
      - {name: BASERA_CLUSTER__DEFAULT_MEMORY, value: {{ .Values.cluster.defaultMemory | quote }}}
      - {name: BASERA_CLUSTER__RESERVED_MEMORY, value: {{ .Values.cluster.reservedMemory | default "512Mi" | quote }}}
      - {name: BASERA_CLUSTER__ROUTER, value: {{ include "basera.routerUrl" . | quote }}}
      - {name: BASERA_CLUSTER__POOL, value: {{ include "basera.poolName" . | quote }}}
      - {name: BASERA_CLUSTER__SECRET_FILE, value: /etc/basera/pool/secret}
      {{- with .Values.cluster.snapshots }}
      {{- if .keySecretName }}
      - {name: BASERA_SNAPSHOTS__SECRET_KEY_FILE, value: /etc/basera/snapshot-key/key}
      {{- with .previousKeys }}
      {{- $files := list }}
      {{- range . }}{{ $files = append $files (printf "/etc/basera/snapshot-key/%s" .) }}{{ end }}
      - {name: BASERA_SNAPSHOTS__PREVIOUS_KEY_FILES, value: {{ toJson $files | quote }}}
      {{- end }}
      - {name: BASERA_SNAPSHOTS__REQUIRE_ENCRYPTION, value: {{ .requireEncryption | quote }}}
      {{- end }}
      {{- end }}
      {{- if and (eq .Values.mode "pool") .Values.pool.tenant }}
      - {name: BASERA_CLUSTER__TENANT, value: {{ .Values.pool.tenant | quote }}}
      {{- end }}
      - {name: BASERA_AGENTS__BACKUP_EVERY, value: {{ .Values.agents.backupEvery | default "off" | quote }}}
      - {name: BASERA_CLUSTER__SUSPEND_WHEN_CUT_OFF, value: {{ ne (toString (dig "recovery" "suspendWhenCutOff" true .Values.cluster)) "false" | quote }}}
      {{- end }}
      # A single daemon keeps the same floor as a chunk.
      {{- with .Values.cluster.disk }}
      - {name: BASERA_CLUSTER__DISK__FLOOR, value: {{ .floor | default "50Gi" | quote }}}
      - {name: BASERA_CLUSTER__DISK__FLOOR_PERCENT, value: {{ .floorPercent | quote }}}
      - {name: BASERA_CLUSTER__DISK__OVERCOMMIT, value: {{ .overcommit | default "3" | quote }}}
      - {name: BASERA_CLUSTER__DISK__RESERVE_CHECKPOINTS, value: {{ .reserveCheckpoints | quote }}}
      {{- end }}
      - {name: BASERA_AGENTS__IDLE_TIMEOUT, value: {{ .Values.agents.idleTimeout | quote }}}
      - {name: BASERA_AGENTS__SUSPEND_AFTER, value: {{ .Values.agents.suspendAfter | quote }}}
      - {name: BASERA_AGENTS__JOURNAL_SYNC, value: {{ .Values.agents.journalSync | quote }}}
      - {name: BASERA_AGENTS__JOURNAL_INTERVAL, value: {{ .Values.agents.journalInterval | quote }}}
      - {name: BASERA_AGENTS__WARM_CONCURRENCY, value: {{ .Values.agents.warmConcurrency | default 0 | quote }}}
      {{- if .Values.api.enabled }}
      - {name: BASERA_API__LISTEN, value: "0.0.0.0:{{ .Values.api.port }}"}
      {{- if not $chunk }}
      - {name: BASERA_API__ADMIN_TOKEN_FILE, value: /etc/basera/admin/token}
      {{- end }}
      {{- if .Values.api.tlsSecretName }}
      - {name: BASERA_API__TLS_CERT, value: /etc/basera/tls/tls.crt}
      - {name: BASERA_API__TLS_KEY, value: /etc/basera/tls/tls.key}
      {{- else }}
      - {name: BASERA_API__ALLOW_PLAINTEXT, value: "true"}
      {{- end }}
      {{- end }}
      {{- if .Values.metrics.enabled }}
      - {name: BASERA_METRICS__LISTEN, value: "0.0.0.0:{{ .Values.metrics.port }}"}
      {{- end }}
      {{- if and .Values.gateway.enabled (not $chunk) }}
      - {name: BASERA_GATEWAY__LISTEN, value: "0.0.0.0:{{ .Values.gateway.port }}"}
      - {name: BASERA_GATEWAY__TENANT, value: {{ .Values.gateway.tenant | quote }}}
      - {name: BASERA_GATEWAY__AGENT_HEADER, value: {{ .Values.gateway.agentHeader | quote }}}
      {{- end }}
      {{- if .Values.images.credentialsSecretName }}
      - {name: BASERA_IMAGES__CREDENTIALS_FILE, value: /etc/basera/registries/config.json}
      {{- end }}
      {{- with .Values.images.registries }}
      - {name: BASERA_IMAGES__REGISTRIES, value: {{ toJson . | quote }}}
      {{- end }}
      {{- with .Values.images.prefetch }}
      - {name: BASERA_IMAGES__PREFETCH, value: {{ toJson . | quote }}}
      {{- end }}
      {{- range $name, $u := (.Values.egress | default dict).upstreams }}
      {{- $key := upper $name }}
      - {name: BASERA_EGRESS__UPSTREAMS__{{ $key }}__ADDRESS, value: {{ $u.address | quote }}}
      {{- with $u.agentHeader }}
      - {name: BASERA_EGRESS__UPSTREAMS__{{ $key }}__AGENT_HEADER, value: {{ . | quote }}}
      {{- end }}
      {{- with $u.tenantHeader }}
      - {name: BASERA_EGRESS__UPSTREAMS__{{ $key }}__TENANT_HEADER, value: {{ . | quote }}}
      {{- end }}
      {{- end }}
      {{- if and .Values.preview.domain (not $chunk) }}
      - {name: BASERA_PREVIEW__DOMAIN, value: {{ .Values.preview.domain | quote }}}
      {{- end }}
      {{- with .Values.tracing.otlpEndpoint }}
      - {name: BASERA_TRACING__OTLP_ENDPOINT, value: {{ . | quote }}}
      {{- end }}
      - {name: BASERA_JANITOR__INTERVAL, value: {{ .Values.janitor.interval | quote }}}
      - {name: BASERA_JANITOR__IMAGE_CACHE_MAX, value: {{ .Values.janitor.imageCacheMax | quote }}}
      - {name: BASERA_JANITOR__GRACE, value: {{ .Values.janitor.grace | quote }}}
      - {name: BASERA_JANITOR__PRUNE_SNAPSHOTS, value: {{ .Values.janitor.pruneSnapshots | quote }}}
      - {name: BASERA_JANITOR__DRY_RUN, value: {{ .Values.janitor.dryRun | quote }}}
      {{- if eq .Values.runtime "gvisor" }}
      - {name: BASERA_GVISOR__IGNORE_CGROUPS, value: {{ .Values.gvisor.ignoreCgroups | quote }}}
      - {name: BASERA_GVISOR__CGROUPS, value: {{ .Values.gvisor.cgroups | quote }}}
      {{- with .Values.gvisor.platform }}
      - {name: BASERA_GVISOR__PLATFORM, value: {{ . | quote }}}
      {{- end }}
      {{- with .Values.gvisor.cpuFeatures }}
      - {name: BASERA_GVISOR__CPU_FEATURES, value: {{ . | quote }}}
      {{- end }}
      {{- with .Values.gvisor.minExecVersion }}
      - {name: BASERA_GVISOR__MIN_EXEC_VERSION, value: {{ . | quote }}}
      {{- end }}
      {{- end }}
      {{- if $accel.enabled }}
      - {name: BASERA_ACCELERATORS__ENABLED, value: "true"}
      - {name: BASERA_ACCELERATORS__CDI_DIRS, value: {{ toJson $accel.cdiDirs | quote }}}
      - name: BASERA_ACCELERATORS__NVIDIA__DEVICES
        value: {{ if kindIs "slice" $accel.nvidia.devices }}{{ join "," $accel.nvidia.devices | quote }}{{ else }}{{ $accel.nvidia.devices | quote }}{{ end }}
      {{- if $accel.nvidia.wholeNode }}
      - {name: BASERA_ACCELERATORS__NVIDIA__WHOLE_HOST, value: "true"}
      # Asks the node's NVIDIA container runtime for the driver files, with no plugin to.
      - {name: NVIDIA_VISIBLE_DEVICES, value: all}
      {{- end }}
      # What the NVIDIA container runtime puts in the pod: the driver libraries and nvidia-smi,
      # which the CDI specs mount into sandboxes.
      - {name: NVIDIA_DRIVER_CAPABILITIES, value: "compute,utility"}
      {{- end }}
    ports:
      {{- if .Values.api.enabled }}
      - {name: api, containerPort: {{ .Values.api.port }}}
      {{- end }}
      {{- if .Values.metrics.enabled }}
      - {name: metrics, containerPort: {{ .Values.metrics.port }}}
      {{- end }}
      {{- if and .Values.gateway.enabled (not $chunk) }}
      - {name: gateway, containerPort: {{ .Values.gateway.port }}}
      {{- end }}
    readinessProbe:
      exec: {command: ["basera", "api-resources"]}
      periodSeconds: 5
      # A busy chunk mustn't look unready: the ReplicaSet removes unready pods first.
      timeoutSeconds: 5
    livenessProbe:
      exec: {command: ["basera", "api-resources"]}
      initialDelaySeconds: 20
      periodSeconds: 20
    securityContext:
      {{- if or (eq .Values.runtime "gvisor") (eq .Values.security "privileged") }}
      privileged: true
      {{- else }}
      allowPrivilegeEscalation: false
      procMount: Unmasked
      seccompProfile: {type: Unconfined}
      appArmorProfile: {type: Unconfined}
      {{- end }}
      {{- if eq .Values.runtime "gvisor" }}
      runAsUser: 0
      runAsGroup: 0
      {{- else }}
      runAsUser: 1000
      runAsGroup: 1000
      {{- end }}
    resources: {{- toYaml $res | nindent 6 }}
    volumeMounts:
      {{- if and $chunk .Values.chunk.stateDir (not .Values.chunk.daemonSet) }}
      # A Deployment chunk's pod name changes every rollout: it takes a free slot on its node
      # instead, so a replacement reuses its predecessor's state and image cache.
      - {name: data, mountPath: /var/lib/basera-slots}
      {{- else }}
      - name: data
        mountPath: /home/basera/.basera
        {{- if and $chunk .Values.chunk.stateDir }}
        subPathExpr: $(BASERA_CLUSTER__CHUNK_ID)
        {{- end }}
      {{- end }}
      {{- if $chunk }}
      - {name: capacity, mountPath: /run/basera/capacity, readOnly: true}
      - {name: pool, mountPath: /etc/basera/pool, readOnly: true}
      {{- if .Values.cluster.snapshots.keySecretName }}
      - {name: snapshot-key, mountPath: /etc/basera/snapshot-key, readOnly: true}
      {{- end }}
      {{- end }}
      {{- if and .Values.api.enabled (not $chunk) }}
      - {name: admin-token, mountPath: /etc/basera/admin, readOnly: true}
      {{- end }}
      {{- if .Values.api.tlsSecretName }}
      - {name: tls, mountPath: /etc/basera/tls, readOnly: true}
      {{- end }}
      {{- if .Values.images.credentialsSecretName }}
      - {name: registries, mountPath: /etc/basera/registries, readOnly: true}
      {{- end }}
      {{- if $accel.enabled }}
      {{- range $i, $d := $accel.cdiDirs }}
      - {name: cdi-{{ $i }}, mountPath: {{ $d }}, readOnly: true}
      {{- end }}
      {{- end }}
{{- if and $accel.enabled $accel.claims }}
resourceClaims: {{- toYaml $accel.claims | nindent 2 }}
{{- end }}
{{- if and (ne .Values.runtime "gvisor") (eq .Values.security "unconfined") }}
hostUsers: false
{{- end }}
securityContext:
  fsGroup: {{ if eq .Values.runtime "gvisor" }}0{{ else }}1000{{ end }}
volumes:
  {{- if $accel.enabled }}
  {{- range $i, $d := $accel.cdiDirs }}
  - name: cdi-{{ $i }}
    hostPath: {path: {{ $d }}, type: DirectoryOrCreate}
  {{- end }}
  {{- end }}
  {{- if and .Values.api.enabled (not $chunk) }}
  - name: admin-token
    secret: {secretName: {{ include "basera.adminSecret" . }}, defaultMode: 0440}
  {{- end }}
  {{- if .Values.api.tlsSecretName }}
  - name: tls
    secret: {secretName: {{ .Values.api.tlsSecretName }}, defaultMode: 0440}
  {{- end }}
  {{- if .Values.images.credentialsSecretName }}
  - name: registries
    secret: {secretName: {{ .Values.images.credentialsSecretName }}, defaultMode: 0440}
  {{- end }}
  {{- if $chunk }}
  - name: data
    {{- if .Values.chunk.stateDir }}
    hostPath: {path: {{ .Values.chunk.stateDir }}, type: DirectoryOrCreate}
    {{- else }}
    emptyDir: {}
    {{- end }}
  - name: capacity
    downwardAPI:
      items:
        - path: cpu_millicores
          resourceFieldRef: {containerName: basera, resource: limits.cpu, divisor: 1m}
        - path: memory_bytes
          resourceFieldRef: {containerName: basera, resource: limits.memory, divisor: "1"}
  - name: pool
    secret: {secretName: {{ include "basera.poolSecret" . }}, defaultMode: 0440}
  {{- with .Values.cluster.snapshots.keySecretName }}
  - name: snapshot-key
    secret: {secretName: {{ . }}, defaultMode: 0440}
  {{- end }}
  {{- else if not .Values.persistence.enabled }}
  - name: data
    emptyDir: {}
  {{- end }}
{{- with .Values.nodeSelector }}
nodeSelector: {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations: {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.affinity }}
affinity: {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* Where the routers, the bundled Postgres and the pool-secret job run. */}}
{{- define "basera.controlPlacement" -}}
{{- include "basera.placement" .Values.cluster.placement }}
{{- end -}}

{{/* With avoidChunks and no affinity given, off nodes running chunks, whose disk IO can stall the store's fsyncs. */}}
{{- define "basera.placement" -}}
{{- with .nodeSelector }}
nodeSelector: {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .tolerations }}
tolerations: {{- toYaml . | nindent 2 }}
{{- end }}
{{- if .affinity }}
affinity: {{- toYaml .affinity | nindent 2 }}
{{- else if .avoidChunks }}
affinity:
  podAntiAffinity:
    # Preferred, so a cluster of one or two nodes still schedules.
    preferredDuringSchedulingIgnoredDuringExecution:
      - weight: 100
        podAffinityTerm:
          topologyKey: kubernetes.io/hostname
          namespaceSelector: {}
          labelSelector:
            matchLabels:
              app.kubernetes.io/name: basera
              app.kubernetes.io/component: chunk
{{- end }}
{{- end -}}
