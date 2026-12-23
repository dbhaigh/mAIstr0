// Package benchrun profiles.go defines representative model, engine, and topology
// profiles for hardware-backed performance qualification.
package benchrun

// ModelProfiles returns representative model configurations for qualification.
// These cover small, medium, and large models with different quantisations.
func ModelProfiles() []ModelProfile {
	return []ModelProfile{
		{
			Name:           "llama-3.2-3b-instruct",
			Revision:       "q4_k_m",
			Format:         "gguf",
			Quantization:   "Q4_K_M",
			ContextSize:    4096,
			ParametersB:    3,
			FileSizeBytes:  2019377376,
			FileHashSHA256: "dde5aa3fc5ffc17176b5e8bdc82f587b24b2678c6c66101bf7da77af9f7ccdff",
		},
		{
			Name:           "llama-3.1-8b-instruct",
			Revision:       "q4_k_m",
			Format:         "gguf",
			Quantization:   "Q4_K_M",
			ContextSize:    8192,
			ParametersB:    8,
			FileSizeBytes:  4920766272,
			FileHashSHA256: "example-hash-8b-q4k-m",
		},
		{
			Name:           "llama-3.1-70b-instruct",
			Revision:       "q4_k_m",
			Format:         "gguf",
			Quantization:   "Q4_K_M",
			ContextSize:    16384,
			ParametersB:    70,
			FileSizeBytes:  40000000000,
			FileHashSHA256: "example-hash-70b-q4k-m",
		},
	}
}

// EngineProfiles returns representative engine configurations for qualification.
func EngineProfiles() []EngineProfile {
	return []EngineProfile{
		{
			Name:       "llama.cpp",
			Version:    "b13559",
			BuildFlags: "-DGGML_VULKAN=ON -DGGML_CUDA=OFF",
			RuntimeSettings: map[string]string{
				"n_gpu_layers": "99",
				"n_ctx":        "4096",
				"n_batch":      "512",
				"threads":      "8",
			},
		},
		{
			Name:       "vllm",
			Version:    "0.6.3",
			BuildFlags: "",
			RuntimeSettings: map[string]string{
				"tensor_parallel_size":   "1",
				"max_model_len":          "4096",
				"gpu_memory_utilization": "0.9",
			},
		},
	}
}

// TopologyProfiles returns representative cluster topologies for qualification.
func TopologyProfiles() []TopologyProfile {
	return []TopologyProfile{
		{
			Name:             "single-node",
			NodeCount:        1,
			NodeIDs:          []string{"node-1"},
			NetworkInterface: "loopback",
			NetworkSpeedGbps: 0,
		},
		{
			Name:             "dual-node",
			NodeCount:        2,
			NodeIDs:          []string{"node-1", "node-2"},
			NetworkInterface: "2.5Gbps-bridge",
			NetworkSpeedGbps: 2.5,
		},
		{
			Name:             "multi-node",
			NodeCount:        4,
			NodeIDs:          []string{"node-1", "node-2", "node-3", "node-4"},
			NetworkInterface: "10Gbps-ethernet",
			NetworkSpeedGbps: 10.0,
		},
	}
}

// WorkloadClasses returns representative workload classes for qualification.
// These cover the required scenario categories:
// - Short interactive prompts (low latency, single token generation)
// - Long-context prompts (high memory, extended context)
// - High-output generation (extended token generation)
// - Concurrent requests (throughput-focused)
// - Mixed workload classes (combined interactive + long-context + high-output)
// - Large task graphs (task decomposition and parallel execution)
// - Memory-intensive operations (large model, high context)
// - Cold-start scenarios (operator-cold requires single request, no warmup)
func WorkloadClasses() []Workload {
	return []Workload{
		// Short interactive prompts (low latency, single token generation)
		{
			Name:          "interactive-short",
			Model:         "llama-3.2-3b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   50,
			OutputTokens:  128,
			Concurrency:   1,
			Requests:      100,
			Warmup:        10,
			Stream:        true,
			LoadState:     "warm",
		},
		{
			Name:          "interactive-short-multi",
			Model:         "llama-3.2-3b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   50,
			OutputTokens:  128,
			Concurrency:   8,
			Requests:      100,
			Warmup:        10,
			Stream:        true,
			LoadState:     "warm",
		},

		// Long-context prompts (high memory, extended context)
		{
			Name:          "long-context",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   4000,
			OutputTokens:  256,
			Concurrency:   1,
			Requests:      50,
			Warmup:        5,
			Stream:        true,
			LoadState:     "warm",
		},
		{
			Name:          "long-context-concurrent",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   4000,
			OutputTokens:  256,
			Concurrency:   4,
			Requests:      50,
			Warmup:        5,
			Stream:        true,
			LoadState:     "warm",
		},

		// High-output generation (extended token generation)
		{
			Name:          "high-output",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   200,
			OutputTokens:  2048,
			Concurrency:   1,
			Requests:      30,
			Warmup:        3,
			Stream:        true,
			LoadState:     "warm",
		},
		{
			Name:          "high-output-concurrent",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   200,
			OutputTokens:  2048,
			Concurrency:   4,
			Requests:      30,
			Warmup:        3,
			Stream:        true,
			LoadState:     "warm",
		},

		// Concurrent requests (throughput-focused)
		{
			Name:          "concurrent-throughput",
			Model:         "llama-3.2-3b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   100,
			OutputTokens:  512,
			Concurrency:   16,
			Requests:      200,
			Warmup:        20,
			Stream:        true,
			LoadState:     "warm",
		},
		{
			Name:          "concurrent-throughput-high",
			Model:         "llama-3.2-3b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   100,
			OutputTokens:  512,
			Concurrency:   32,
			Requests:      200,
			Warmup:        20,
			Stream:        true,
			LoadState:     "warm",
		},

		// Mixed workload classes (combined interactive + long-context + high-output)
		{
			Name:          "mixed-workload",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   500,
			OutputTokens:  512,
			Concurrency:   8,
			Requests:      100,
			Warmup:        10,
			Stream:        true,
			LoadState:     "warm",
		},
		{
			Name:          "mixed-workload-concurrent",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   500,
			OutputTokens:  512,
			Concurrency:   16,
			Requests:      100,
			Warmup:        10,
			Stream:        true,
			LoadState:     "warm",
		},

		// Large task graphs (task decomposition and parallel execution)
		{
			Name:          "task-graph-parallel",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   300,
			OutputTokens:  256,
			Concurrency:   8,
			Requests:      50,
			Warmup:        5,
			Stream:        false,
			LoadState:     "warm",
		},
		{
			Name:          "task-graph-sequential",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   300,
			OutputTokens:  256,
			Concurrency:   1,
			Requests:      50,
			Warmup:        5,
			Stream:        false,
			LoadState:     "warm",
		},

		// Memory-intensive operations (large model, high context)
		{
			Name:          "memory-intensive",
			Model:         "llama-3.1-70b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   1000,
			OutputTokens:  1024,
			Concurrency:   1,
			Requests:      20,
			Warmup:        2,
			Stream:        true,
			LoadState:     "warm",
		},
		{
			Name:          "memory-intensive-concurrent",
			Model:         "llama-3.1-70b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   1000,
			OutputTokens:  1024,
			Concurrency:   4,
			Requests:      20,
			Warmup:        2,
			Stream:        true,
			LoadState:     "warm",
		},

		// Cold-start scenarios (operator-cold requires single request, no warmup)
		{
			Name:          "cold-start",
			Model:         "llama-3.1-8b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   100,
			OutputTokens:  128,
			Concurrency:   1,
			Requests:      1,
			Warmup:        0,
			Stream:        true,
			LoadState:     "operator-cold",
		},
		{
			Name:          "cold-start-large",
			Model:         "llama-3.1-70b-instruct",
			ModelRevision: "q4_k_m",
			PromptWords:   500,
			OutputTokens:  512,
			Concurrency:   1,
			Requests:      1,
			Warmup:        0,
			Stream:        true,
			LoadState:     "operator-cold",
		},
	}
}
