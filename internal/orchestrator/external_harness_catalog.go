package orchestrator

import (
	"os"
	"strings"

	"github.com/maistr0/maistr0/internal/agent"
	"github.com/maistr0/maistr0/internal/harnessmgr"
)

type externalHarnessDefinition struct {
	name         string
	command      string
	workspaceEnv string
	requiredEnv  []string
	execution    agent.ExecutionProfile
}

func externalHarnessCatalog() []harnessmgr.BackendView {
	definitions := []externalHarnessDefinition{
		{
			name: "claude-code", command: "claude",
			workspaceEnv: "MAISTR0_CLAUDE_CODE_WORKSPACE",
			requiredEnv: []string{
				"MAISTR0_CLAUDE_CODE_WORKSPACE",
				"ANTHROPIC_API_KEY",
			},
			execution: localExecutionProfile(
				"", "Built-in tools are disabled; not an OS sandbox.",
				"No mAIstr0 approval flow; external tool access is disabled.",
			),
		},
		{
			name: "codex", command: "codex",
			workspaceEnv: "MAISTR0_CODEX_WORKSPACE",
			requiredEnv: []string{
				"MAISTR0_CODEX_WORKSPACE",
				"MAISTR0_CODEX_HOME",
			},
			execution: localExecutionProfile(
				"", "Codex read-only sandbox; not workspace-isolated.",
				"Actions outside the read-only sandbox are denied.",
			),
		},
		{
			name: "opencode", command: "opencode",
			workspaceEnv: "MAISTR0_OPENCODE_WORKSPACE",
			requiredEnv: []string{
				"MAISTR0_OPENCODE_MODE",
				"MAISTR0_OPENCODE_WORKSPACE",
				"MAISTR0_OPENCODE_HOME",
			},
			execution: opencodeExecutionProfile(),
		},
		{
			name: "gemini-cli", command: "gemini",
			workspaceEnv: "MAISTR0_GEMINI_WORKSPACE",
			requiredEnv: []string{
				"MAISTR0_GEMINI_WORKSPACE",
				"MAISTR0_GEMINI_HOME",
				"MAISTR0_GEMINI_SANDBOX",
				"MAISTR0_GEMINI_AUTH_MODE",
			},
			execution: localExecutionProfile(
				"", "Gemini CLI sandbox configured by the operator.",
				"Fixed to plan approval mode; no mAIstr0 approval interaction.",
			),
		},
		{
			name:         "openhands",
			workspaceEnv: "MAISTR0_OPENHANDS_WORKSPACE",
			requiredEnv: []string{
				"MAISTR0_OPENHANDS_SERVER_URL",
				"MAISTR0_OPENHANDS_SESSION_API_KEY",
				"MAISTR0_OPENHANDS_WORKSPACE",
				"MAISTR0_OPENHANDS_MODEL",
				"MAISTR0_OPENHANDS_SESSION_DIR",
			},
			execution: serverExecutionProfile(
				configuredPath("MAISTR0_OPENHANDS_SERVER_URL"), "",
				"OpenHands LocalWorkspace; not an OS security boundary.",
				"No mAIstr0 approval flow; server uses NeverConfirm.",
			),
		},
		{
			name: "hermes",
			requiredEnv: []string{
				"MAISTR0_HERMES_SERVER_URL",
				"MAISTR0_HERMES_API_KEY",
				"MAISTR0_HERMES_SESSION_DIR",
			},
			execution: serverExecutionProfile(
				configuredPath("MAISTR0_HERMES_SERVER_URL"), "",
				"Gateway-controlled; isolation is not reported by the adapter.",
				"Approval behavior is gateway-controlled.",
			),
		},
	}

	catalog := make([]harnessmgr.BackendView, 0, len(definitions))
	for _, definition := range definitions {
		_, discovered := agent.DiscoverExecutable(definition.command)
		if definition.command == "" {
			_, discovered = os.LookupEnv(definition.requiredEnv[0])
		}
		workspace := strings.TrimSpace(os.Getenv(definition.workspaceEnv))
		execution := definition.execution
		execution.Workspace = workspace
		reason := "Not configured. Complete the required environment configuration and restart mAIstr0."
		if discovered && definition.command != "" {
			reason = "Installed CLI discovered. Complete the required environment configuration and restart mAIstr0."
		}
		catalog = append(catalog, harnessmgr.BackendView{
			Name: definition.name, Discovered: discovered, Reason: reason,
			RequiredEnv: append([]string(nil), definition.requiredEnv...),
			Execution:   execution,
		})
	}
	return catalog
}
