package supervisor

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/config"
)

func TestReadConfiguredHuggingFaceModelIncludesWeightSizesAndContext(t *testing.T) {
	modelDir := t.TempDir()
	writeTestHuggingFaceModel(t, modelDir, 2048)

	profile, err := readConfiguredModelPath(modelDir, []string{modelDir}, 8192)
	if err != nil {
		t.Fatal(err)
	}
	if profile.LayerCount != 32 || profile.HiddenSize != 4096 || profile.KVHeads != 8 ||
		profile.HeadDim != 128 || profile.RequestedContext != 8192 || profile.FileSizeBytes != 2048 {
		t.Fatalf("parsed model profile = %+v", profile)
	}
}

func TestReadCachedHuggingFaceModelUsesConfiguredCacheAndModelID(t *testing.T) {
	cacheRoot := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cacheRoot)
	t.Setenv("HF_HOME", "")
	snapshot := filepath.Join(cacheRoot, "models--org--model", "snapshots", "revision")
	writeTestHuggingFaceModel(t, snapshot, 4096)

	profile, err := readCachedHuggingFaceModel("org/model", 2048)
	if err != nil {
		t.Fatal(err)
	}
	if profile.Name != "org/model" || profile.RequestedContext != 2048 || profile.FileSizeBytes != 4096 {
		t.Fatalf("cached model profile = %+v", profile)
	}
}

func TestManagerModelProfileUsesConfiguredHuggingFaceModelID(t *testing.T) {
	cacheRoot := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cacheRoot)
	t.Setenv("HF_HOME", "")
	writeTestHuggingFaceModel(
		t,
		filepath.Join(cacheRoot, "models--org--model", "snapshots", "revision"),
		4096,
	)
	binaryPath, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	manager := &Manager{engines: map[string]*managedEngine{
		"model-engine": {
			config: config.ManagedEngineConfig{
				ID: "model-engine", Kind: config.ManagedEngineVLLM,
				BinaryPath: binaryPath, ModelID: "org/model",
			},
			binaryAllowlist: []string{filepath.Dir(binaryPath)},
		},
	}}

	profile, err := manager.ModelProfile("model-engine", 4096)
	if err != nil {
		t.Fatal(err)
	}
	if profile.Name != "org/model" || profile.RequestedContext != 4096 || profile.FileSizeBytes != 4096 {
		t.Fatalf("managed model profile = %+v", profile)
	}
}

func TestManagerModelProfileUsesAllowListedLocalModelDirectory(t *testing.T) {
	modelDir := t.TempDir()
	writeTestHuggingFaceModel(t, modelDir, 4096)
	binaryPath, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	manager := &Manager{engines: map[string]*managedEngine{
		"model-engine": {
			config: config.ManagedEngineConfig{
				ID: "model-engine", Kind: config.ManagedEngineVLLM,
				BinaryPath: binaryPath, ModelPath: modelDir,
			},
			binaryAllowlist: []string{filepath.Dir(binaryPath)},
			modelAllowlist:  []string{modelDir},
		},
	}}

	profile, err := manager.ModelProfile("model-engine", 4096)
	if err != nil {
		t.Fatal(err)
	}
	if profile.Name != filepath.Base(modelDir) || profile.FileSizeBytes != 4096 {
		t.Fatalf("local managed model profile = %+v", profile)
	}
}

func TestReadCachedHuggingFaceModelRejectsMissingWeights(t *testing.T) {
	cacheRoot := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cacheRoot)
	t.Setenv("HF_HOME", "")
	snapshot := filepath.Join(cacheRoot, "models--org--model", "snapshots", "revision")
	if err := os.MkdirAll(snapshot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapshot, "config.json"), []byte(testHuggingFaceConfig), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := readCachedHuggingFaceModel("org/model", 4096); err == nil {
		t.Fatal("cached model without measurable weights was accepted")
	}
}

func TestReadCachedHuggingFaceModelRejectsPathTraversalID(t *testing.T) {
	if _, err := readCachedHuggingFaceModel("../outside", 4096); err == nil {
		t.Fatal("model ID containing path traversal was accepted")
	}
	if _, err := readCachedHuggingFaceModel(`org\outside`, 4096); err == nil {
		t.Fatal("model ID containing a platform path separator was accepted")
	}
}

const testHuggingFaceConfig = `{
  "model_type": "llama",
  "num_hidden_layers": 32,
  "hidden_size": 4096,
  "num_attention_heads": 32,
  "num_key_value_heads": 8,
  "head_dim": 128,
  "max_position_embeddings": 32768,
  "quantization_config": {"bits": 4}
}`

func writeTestHuggingFaceModel(t *testing.T, directory string, weightSize int) {
	t.Helper()
	if err := os.MkdirAll(directory, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "config.json"), []byte(testHuggingFaceConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "model.safetensors"), make([]byte, weightSize), 0o600); err != nil {
		t.Fatal(err)
	}
}

func vllmReportManager(t *testing.T, engines ...config.ManagedEngineConfig) *Manager {
	t.Helper()
	manager := &Manager{engines: make(map[string]*managedEngine, len(engines))}
	for _, engine := range engines {
		manager.engines[engine.ID] = &managedEngine{config: engine}
	}
	return manager
}

func TestVLLMModelsReportsCachedModelIDEngines(t *testing.T) {
	cacheRoot := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cacheRoot)
	t.Setenv("HF_HOME", "")
	writeTestHuggingFaceModel(t, filepath.Join(cacheRoot, "models--org--model", "snapshots", "revision"), 4096)
	localDir := t.TempDir()
	writeTestHuggingFaceModel(t, localDir, 4096)
	manager := vllmReportManager(t,
		config.ManagedEngineConfig{ID: "vllm-b", Kind: config.ManagedEngineVLLM, ModelID: "org/missing"},
		config.ManagedEngineConfig{ID: "vllm-a", Kind: config.ManagedEngineVLLM, ModelID: "org/model"},
		// vLLM serves a path-configured model under its node-specific path,
		// so it is not offered for deployment by name.
		config.ManagedEngineConfig{ID: "vllm-path", Kind: config.ManagedEngineVLLM, ModelPath: localDir},
		config.ManagedEngineConfig{ID: "head", Kind: config.ManagedEngineLlamaServer, ModelID: "org/model"},
	)

	models := manager.VLLMModels()
	if len(models) != 2 || models[0].EngineID != "vllm-a" || models[1].EngineID != "vllm-b" {
		t.Fatalf("reported engines = %+v, want the two model_id vLLM engines in ID order", models)
	}
	cached := models[0]
	if cached.Model != "org/model" || cached.Error != "" || !cached.WeightsCached || cached.Profile == nil ||
		!strings.HasPrefix(cached.Revision, "sha256:") {
		t.Fatalf("cached model report = %+v", cached)
	}
	// The profile carries the model's declared context, which is what a
	// managed vLLM engine runs with.
	if cached.Profile.Name != "org/model" || cached.Profile.RequestedContext != 32768 ||
		cached.Profile.FileSizeBytes != 4096 || cached.Profile.LayerCount != 32 {
		t.Fatalf("cached model profile = %+v", cached.Profile)
	}
	missing := models[1]
	if missing.Model != "org/missing" || missing.Error != vllmModelNotCached || missing.WeightsCached ||
		missing.Profile != nil || missing.Revision != "" {
		t.Fatalf("uncached model report = %+v", missing)
	}
}

func TestVLLMModelRevisionFollowsConfigAndWeightFiles(t *testing.T) {
	cacheRoot := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cacheRoot)
	t.Setenv("HF_HOME", "")
	snapshot := filepath.Join(cacheRoot, "models--org--model", "snapshots", "revision")
	writeTestHuggingFaceModel(t, snapshot, 4096)
	manager := vllmReportManager(t, config.ManagedEngineConfig{ID: "vllm", Kind: config.ManagedEngineVLLM, ModelID: "org/model"})
	revision := func() string {
		t.Helper()
		models := manager.VLLMModels()
		if len(models) != 1 || models[0].Error != "" {
			t.Fatalf("report = %+v", models)
		}
		return models[0].Revision
	}
	original := revision()
	if again := revision(); again != original {
		t.Fatalf("revision changed without a file change: %s then %s", original, again)
	}

	// A second copy of the same files, as another node would hold, agrees.
	otherRoot := t.TempDir()
	writeTestHuggingFaceModel(t, filepath.Join(otherRoot, "models--org--model", "snapshots", "other-name"), 4096)
	t.Setenv("HF_HUB_CACHE", otherRoot)
	if other := revision(); other != original {
		t.Fatalf("identical files produced different revisions: %s and %s", original, other)
	}
	t.Setenv("HF_HUB_CACHE", cacheRoot)

	if err := os.WriteFile(filepath.Join(snapshot, "model.safetensors"), make([]byte, 4097), 0o600); err != nil {
		t.Fatal(err)
	}
	resized := revision()
	if resized == original {
		t.Fatal("revision did not change when a weight file changed size")
	}
	if err := os.WriteFile(filepath.Join(snapshot, "config.json"), []byte(strings.Replace(testHuggingFaceConfig, `"llama"`, `"llama" `, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if revision() == resized {
		t.Fatal("revision did not change when config.json changed")
	}
}

func TestVLLMModelsRefusesModelsThatCannotBePlanned(t *testing.T) {
	cacheRoot := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cacheRoot)
	t.Setenv("HF_HOME", "")
	snapshot := filepath.Join(cacheRoot, "models--org--model", "snapshots", "revision")
	writeTestHuggingFaceModel(t, snapshot, 4096)
	manager := vllmReportManager(t, config.ManagedEngineConfig{ID: "vllm", Kind: config.ManagedEngineVLLM, ModelID: "org/model"})
	for name, configJSON := range map[string]string{
		"no declared context": strings.Replace(testHuggingFaceConfig, `"max_position_embeddings": 32768,`, "", 1),
		"unreadable config":   "{",
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(filepath.Join(snapshot, "config.json"), []byte(configJSON), 0o600); err != nil {
				t.Fatal(err)
			}
			models := manager.VLLMModels()
			if len(models) != 1 || models[0].Error != vllmModelProfileUnavailable || models[0].Profile != nil ||
				models[0].WeightsCached || models[0].Model != "org/model" {
				t.Fatalf("report = %+v, want a fixed reason and no profile", models)
			}
		})
	}
}
