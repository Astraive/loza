package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type k8sObjectMeta struct {
	Name   string            `yaml:"name"`
	Labels map[string]string `yaml:"labels"`
}

type k8sPodSecurityContext struct {
	RunAsNonRoot *bool  `yaml:"runAsNonRoot"`
	RunAsUser    *int64 `yaml:"runAsUser"`
	FSGroup      *int64 `yaml:"fsGroup"`
}

type k8sCapabilities struct {
	Drop []string `yaml:"drop"`
}

type k8sContainerSecurityContext struct {
	Capabilities             *k8sCapabilities `yaml:"capabilities"`
	AllowPrivilegeEscalation *bool            `yaml:"allowPrivilegeEscalation"`
	ReadOnlyRootFilesystem   *bool            `yaml:"readOnlyRootFilesystem"`
}

type k8sSecretKeyRef struct {
	Name string `yaml:"name"`
	Key  string `yaml:"key"`
}

type k8sEnvVarSource struct {
	SecretKeyRef *k8sSecretKeyRef `yaml:"secretKeyRef"`
}

type k8sEnvVar struct {
	Name      string           `yaml:"name"`
	Value     string           `yaml:"value"`
	ValueFrom *k8sEnvVarSource `yaml:"valueFrom"`
}

type k8sVolumeMount struct {
	Name      string `yaml:"name"`
	MountPath string `yaml:"mountPath"`
	ReadOnly  bool   `yaml:"readOnly"`
}

type k8sContainer struct {
	Name            string                       `yaml:"name"`
	Args            []string                     `yaml:"args"`
	Env             []k8sEnvVar                  `yaml:"env"`
	VolumeMounts    []k8sVolumeMount             `yaml:"volumeMounts"`
	SecurityContext *k8sContainerSecurityContext `yaml:"securityContext"`
}

type k8sPVCVolumeSource struct {
	ClaimName string `yaml:"claimName"`
}

type k8sConfigMapVolumeSource struct {
	Name string `yaml:"name"`
}

type k8sVolume struct {
	Name                  string                    `yaml:"name"`
	ConfigMap             *k8sConfigMapVolumeSource `yaml:"configMap"`
	EmptyDir              map[string]any            `yaml:"emptyDir"`
	PersistentVolumeClaim *k8sPVCVolumeSource       `yaml:"persistentVolumeClaim"`
}

type k8sDeployment struct {
	APIVersion string        `yaml:"apiVersion"`
	Kind       string        `yaml:"kind"`
	Metadata   k8sObjectMeta `yaml:"metadata"`
	Spec       struct {
		Replicas *int `yaml:"replicas"`
		Template struct {
			Spec struct {
				SecurityContext *k8sPodSecurityContext `yaml:"securityContext"`
				Containers      []k8sContainer         `yaml:"containers"`
				Volumes         []k8sVolume            `yaml:"volumes"`
			} `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

type k8sConfigMap struct {
	APIVersion string            `yaml:"apiVersion"`
	Kind       string            `yaml:"kind"`
	Metadata   k8sObjectMeta     `yaml:"metadata"`
	Data       map[string]string `yaml:"data"`
}

type k8sPVC struct {
	APIVersion string        `yaml:"apiVersion"`
	Kind       string        `yaml:"kind"`
	Metadata   k8sObjectMeta `yaml:"metadata"`
	Spec       struct {
		AccessModes []string `yaml:"accessModes"`
		Resources   struct {
			Requests map[string]string `yaml:"requests"`
		} `yaml:"resources"`
	} `yaml:"spec"`
}

type composeFile struct {
	Services map[string]struct {
		Build struct {
			Context    string `yaml:"context"`
			Dockerfile string `yaml:"dockerfile"`
		} `yaml:"build"`
		Command []string `yaml:"command"`
		Volumes []string `yaml:"volumes"`
	} `yaml:"services"`
}

func TestProdExampleConfigLoadsWithSecrets(t *testing.T) {
	t.Setenv("COLLECTOR_AUTH_SERVER_SECRET", "test-server-secret-value")
	t.Setenv("COLLECTOR_API_KEY", "lz_sec_live_kprod12345_testsecretvalue")
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "test-storage-encryption-key")

	path := filepath.Join("..", "..", "configs", "loza.prod.yaml")
	cfg, err := loadCollectorConfigFromArgs([]string{"-c", path})
	if err != nil {
		t.Fatalf("load %s: %v", path, err)
	}
	if !cfg.authEnabled {
		t.Fatal("loza.prod.yaml must enable authentication")
	}
	if cfg.authServerSecret != "test-server-secret-value" {
		t.Fatalf("authServerSecret = %q, want %q", cfg.authServerSecret, "test-server-secret-value")
	}
	state := &collectorState{cfg: cfg}
	if err := initializeAuthState(state); err != nil {
		t.Fatalf("initializeAuthState failed for loza.prod.yaml: %v", err)
	}
}

func TestProdExampleConfigRejectsMissingServerSecret(t *testing.T) {
	t.Setenv("COLLECTOR_AUTH_SERVER_SECRET", "")
	t.Setenv("COLLECTOR_API_KEY", "lz_sec_live_kprod12345_testsecretvalue")
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "test-storage-encryption-key")

	path := filepath.Join("..", "..", "configs", "loza.prod.yaml")
	if _, err := loadCollectorConfigFromArgs([]string{"-c", path}); err == nil {
		t.Fatal("expected loza.prod.yaml to fail validation when COLLECTOR_AUTH_SERVER_SECRET is unset")
	}
}

func TestCollectorK8sManifests(t *testing.T) {
	k8sDir := filepath.Join("..", "..", "deploy", "k8s")

	// Parse Deployment
	depBytes, err := os.ReadFile(filepath.Join(k8sDir, "collector-deployment.yaml"))
	if err != nil {
		t.Fatalf("read collector-deployment.yaml: %v", err)
	}
	var dep k8sDeployment
	if err := yaml.Unmarshal(depBytes, &dep); err != nil {
		t.Fatalf("unmarshal collector-deployment.yaml: %v", err)
	}
	if dep.Kind != "Deployment" {
		t.Fatalf("kind = %q, want Deployment", dep.Kind)
	}
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 {
		t.Fatalf("replicas = %v, want 1", dep.Spec.Replicas)
	}

	// Pod securityContext must align with UID 10001 in collector/Dockerfile
	podSC := dep.Spec.Template.Spec.SecurityContext
	if podSC == nil {
		t.Fatal("pod securityContext is nil")
	}
	if podSC.RunAsNonRoot == nil || !*podSC.RunAsNonRoot {
		t.Error("pod securityContext.runAsNonRoot must be true")
	}
	if podSC.RunAsUser == nil || *podSC.RunAsUser != 10001 {
		t.Errorf("pod securityContext.runAsUser = %v, want 10001", podSC.RunAsUser)
	}
	if podSC.FSGroup == nil || *podSC.FSGroup != 10001 {
		t.Errorf("pod securityContext.fsGroup = %v, want 10001", podSC.FSGroup)
	}

	if len(dep.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("containers count = %d, want 1", len(dep.Spec.Template.Spec.Containers))
	}
	ctr := dep.Spec.Template.Spec.Containers[0]

	// Container securityContext hardening
	if ctr.SecurityContext == nil {
		t.Fatal("container securityContext is nil")
	}
	if ctr.SecurityContext.AllowPrivilegeEscalation == nil || *ctr.SecurityContext.AllowPrivilegeEscalation {
		t.Error("container allowPrivilegeEscalation must be false")
	}
	if ctr.SecurityContext.ReadOnlyRootFilesystem == nil || !*ctr.SecurityContext.ReadOnlyRootFilesystem {
		t.Error("container readOnlyRootFilesystem must be true")
	}
	if ctr.SecurityContext.Capabilities == nil || !slices.Contains(ctr.SecurityContext.Capabilities.Drop, "ALL") {
		t.Error("container capabilities.drop must include ALL")
	}

	// Entrypoint binary must be first arg so docker-entrypoint.sh's `exec "$@"` succeeds
	wantArgs := []string{"loza-collector", "run", "-c", "/etc/loza/config.yaml"}
	if !slices.Equal(ctr.Args, wantArgs) {
		t.Errorf("container args = %v, want %v", ctr.Args, wantArgs)
	}

	// Required secret env vars must be wired via secretKeyRef without hardcoded values
	envByName := make(map[string]k8sEnvVar, len(ctr.Env))
	for _, e := range ctr.Env {
		envByName[e.Name] = e
	}
	requiredSecrets := []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	}
	for _, name := range requiredSecrets {
		e, ok := envByName[name]
		if !ok {
			t.Errorf("missing required env var %q in collector-deployment.yaml", name)
			continue
		}
		if e.Value != "" {
			t.Errorf("env var %q must not hardcode a literal value", name)
		}
		if e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil || e.ValueFrom.SecretKeyRef.Name == "" || e.ValueFrom.SecretKeyRef.Key == "" {
			t.Errorf("env var %q must be wired via secretKeyRef", name)
		}
	}

	// Parse PVC manifest and verify /data uses it instead of emptyDir
	pvcBytes, err := os.ReadFile(filepath.Join(k8sDir, "collector-pvc.yaml"))
	if err != nil {
		t.Fatalf("read collector-pvc.yaml: %v", err)
	}
	var pvc k8sPVC
	if err := yaml.Unmarshal(pvcBytes, &pvc); err != nil {
		t.Fatalf("unmarshal collector-pvc.yaml: %v", err)
	}
	if pvc.Kind != "PersistentVolumeClaim" {
		t.Fatalf("collector-pvc.yaml kind = %q, want PersistentVolumeClaim", pvc.Kind)
	}
	if pvc.Metadata.Name == "" {
		t.Fatal("collector-pvc.yaml metadata.name is empty")
	}
	if len(pvc.Spec.AccessModes) == 0 {
		t.Fatal("collector-pvc.yaml spec.accessModes is empty")
	}
	if pvc.Spec.Resources.Requests["storage"] == "" {
		t.Fatal("collector-pvc.yaml spec.resources.requests.storage is empty")
	}

	var dataMountFound bool
	for _, vm := range ctr.VolumeMounts {
		if vm.Name == "data" && vm.MountPath == "/data" && !vm.ReadOnly {
			dataMountFound = true
		}
	}
	if !dataMountFound {
		t.Error("collector container must mount writable volume 'data' at /data")
	}

	var dataVol *k8sVolume
	for i := range dep.Spec.Template.Spec.Volumes {
		if dep.Spec.Template.Spec.Volumes[i].Name == "data" {
			dataVol = &dep.Spec.Template.Spec.Volumes[i]
			break
		}
	}
	if dataVol == nil {
		t.Fatal("volume 'data' not found in collector-deployment.yaml")
	}
	if dataVol.EmptyDir != nil {
		t.Fatal("volume 'data' must not use emptyDir")
	}
	if dataVol.PersistentVolumeClaim == nil || dataVol.PersistentVolumeClaim.ClaimName != pvc.Metadata.Name {
		t.Fatalf("volume 'data' persistentVolumeClaim = %+v, want claimName %q", dataVol.PersistentVolumeClaim, pvc.Metadata.Name)
	}

	// Parse ConfigMap and verify its config.yaml loads cleanly with the Deployment's env vars
	cmBytes, err := os.ReadFile(filepath.Join(k8sDir, "collector-configmap.yaml"))
	if err != nil {
		t.Fatalf("read collector-configmap.yaml: %v", err)
	}
	var cm k8sConfigMap
	if err := yaml.Unmarshal(cmBytes, &cm); err != nil {
		t.Fatalf("unmarshal collector-configmap.yaml: %v", err)
	}
	cfgYAML, ok := cm.Data["config.yaml"]
	if !ok || strings.TrimSpace(cfgYAML) == "" {
		t.Fatal("collector-configmap.yaml missing data['config.yaml']")
	}

	tmpCfg := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpCfg, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write temp config.yaml: %v", err)
	}

	t.Setenv("COLLECTOR_AUTH_SERVER_SECRET", "test-k8s-server-secret")
	t.Setenv("COLLECTOR_INGEST_KEY_SECRET", "test-k8s-ingest-secret")
	t.Setenv("COLLECTOR_ADMIN_KEY_SECRET", "test-k8s-admin-secret")
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "test-k8s-storage-key")

	cfg, err := loadCollectorConfigFromArgs([]string{"-c", tmpCfg})
	if err != nil {
		t.Fatalf("load collector-configmap.yaml config: %v", err)
	}
	if !cfg.authEnabled {
		t.Fatal("collector-configmap.yaml must enable authentication")
	}
	if cfg.duckDBPath != "/data/loza.db" {
		t.Errorf("duckdb.path = %q, want /data/loza.db", cfg.duckDBPath)
	}
	state := &collectorState{cfg: cfg}
	if err := initializeAuthState(state); err != nil {
		t.Fatalf("initializeAuthState failed for collector-configmap.yaml: %v", err)
	}
}

func TestCollectorComposeFiles(t *testing.T) {
	deployDir := filepath.Join("..", "..", "deploy")
	cases := []struct {
		file      string
		hasWorker bool
	}{
		{file: "docker-compose.yml", hasWorker: false},
		{file: "docker-compose.memory.yml", hasWorker: false},
		{file: "docker-compose.nats.yml", hasWorker: true},
		{file: "docker-compose.redis.yml", hasWorker: true},
	}

	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(deployDir, tc.file))
			if err != nil {
				t.Fatalf("read %s: %v", tc.file, err)
			}
			var cf composeFile
			if err := yaml.Unmarshal(raw, &cf); err != nil {
				t.Fatalf("unmarshal %s: %v", tc.file, err)
			}

			collectorSvc, ok := cf.Services["collector"]
			if !ok {
				t.Fatalf("%s missing 'collector' service", tc.file)
			}
			if len(collectorSvc.Command) == 0 || collectorSvc.Command[0] != "loza-collector" {
				t.Errorf("%s collector command = %v, want first element 'loza-collector'", tc.file, collectorSvc.Command)
			}
			assertConfigOnlyReadOnlyMount(t, tc.file, "collector", collectorSvc.Volumes)

			if tc.hasWorker {
				workerSvc, ok := cf.Services["worker"]
				if !ok {
					t.Fatalf("%s missing 'worker' service", tc.file)
				}
				if len(workerSvc.Command) == 0 || workerSvc.Command[0] != "loza-worker" {
					t.Errorf("%s worker command = %v, want first element 'loza-worker'", tc.file, workerSvc.Command)
				}
				if workerSvc.Build.Dockerfile != "collector/deploy/docker/Dockerfile.worker" {
					t.Errorf("%s worker dockerfile = %q, want collector/deploy/docker/Dockerfile.worker", tc.file, workerSvc.Build.Dockerfile)
				}
				assertConfigOnlyReadOnlyMount(t, tc.file, "worker", workerSvc.Volumes)
			}
		})
	}
}

func assertConfigOnlyReadOnlyMount(t *testing.T, file, svc string, volumes []string) {
	t.Helper()
	var foundConfigMount bool
	for _, v := range volumes {
		parts := strings.Split(v, ":")
		if len(parts) < 2 {
			t.Errorf("%s %s invalid volume spec %q", file, svc, v)
			continue
		}
		target := parts[1]
		if target == "/app" {
			t.Errorf("%s %s must not shadow /app with bind mount %q", file, svc, v)
		}
		if strings.HasSuffix(parts[0], "loza.local.yaml") {
			foundConfigMount = true
			if len(parts) < 3 || !slices.Contains(strings.Split(parts[2], ","), "ro") {
				t.Errorf("%s %s config mount %q must be read-only (:ro)", file, svc, v)
			}
		}
	}
	if !foundConfigMount {
		t.Errorf("%s %s must mount loza.local.yaml read-only", file, svc)
	}
}
