import { refresh } from "../app.ts";
import { loadPairingStatus } from "../components/pairing-dialog.js";
import { fetchJSON } from "../shared/api.js";
import {
  activeChatMode,
  activeSessionIds,
  agentHarnessSelect,
  agentHarnessStatus,
  agentModelSelect,
  agentSettingsTitle,
  agentSidebar,
  agentStepsSelect,
  agentSupportsCoordinatorModel,
  agentTabs,
  agentToolsList,
  chatInput,
  clearDirectChatBtn,
  currentAgentHarness,
  dashboardState,
  isSending,
  newSessionBtn,
  pairingAddress,
  pairingCode,
  pairingConnectButton,
  pairingConnectDialog,
  pairingConnectForm,
  pairingFingerprint,
  pairingState,
  pairingStatus,
  sendMsgBtn,
  sessionListEl,
  setActiveChatMode,
} from "../shared/state.js";
import { renderDirectMessages } from "./orchestrator-chat.js";
import { applyAgentBackend, createNewSession, loadAgentTools, loadClusterModels, renderSessionList, selectSession, sessionsForHarness } from "./orchestrator-sessions.js";

export async function activateAgentTab(harness) {
  if (isSending) return;
  const previousMode = activeChatMode;
  setActiveChatMode(harness);
  if (newSessionBtn) newSessionBtn.disabled = true;
  if (agentHarnessSelect) agentHarnessSelect.disabled = true;
  agentTabs.forEach((tab) => {
    const active = tab.dataset.agent === harness;
    tab.classList.toggle("active", active);
    tab.setAttribute("aria-selected", String(active));
    tab.tabIndex = active ? 0 : -1;
    tab.disabled = true;
  });
  setAgentConsoleMode(harness);
  try {
    if (currentAgentHarness !== harness) {
      const backend = await fetchJSON("/api/agent/backend", {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ harness }),
      });
      applyAgentBackend(backend);
      await loadAgentTools();
    }
    if (dashboardState.agentCapabilities?.model_selection !== false) {
      await loadClusterModels();
    }
    const sessions = sessionsForHarness(harness);
    const rememberedID = activeSessionIds.get(harness);
    const sessionID = sessions.some((session) => session.id === rememberedID)
      ? rememberedID
      : sessions[0]?.id;
    if (sessionID) await selectSession(sessionID);
    else await createNewSession();
  } catch {
    console.error("failed to switch agent tab");
    if (agentHarnessStatus) agentHarnessStatus.textContent = "Could not switch harness. Sensitive details are hidden.";
    setActiveChatMode(previousMode);
    setAgentConsoleMode(previousMode);
    agentTabs.forEach((tab) => {
      const active = tab.dataset.agent === previousMode;
      tab.classList.toggle("active", active);
      tab.setAttribute("aria-selected", String(active));
      tab.tabIndex = active ? 0 : -1;
    });
  } finally {
    agentTabs.forEach((tab) => { tab.disabled = false; });
    if (newSessionBtn) newSessionBtn.disabled = isSending || dashboardState.activeBackendAvailable === false;
    if (agentHarnessSelect) agentHarnessSelect.disabled = false;
    renderSessionList();
  }
}

export function setAgentConsoleMode(mode) {
  const direct = mode === "direct";
  const sessionSection = sessionListEl?.closest(".sidebar-section");
  const settingsSection = agentSettingsTitle?.closest(".sidebar-section");
  const toolsSection = agentToolsList?.closest(".sidebar-section");
  const harnessLabel = agentHarnessSelect?.closest("label");
  const modelLabel = agentModelSelect?.closest("label");
  const stepsLabel = agentStepsSelect?.closest("label");
  const modelLabelText = modelLabel?.querySelector("span");
  const quickPrompts = document.querySelector(".quick-prompts");
  const promptSuggestions = quickPrompts?.closest(".prompt-suggestions");

  if (sessionSection) sessionSection.hidden = direct;
  if (settingsSection) settingsSection.hidden = direct;
  if (toolsSection) toolsSection.hidden = direct || dashboardState.agentCapabilities?.tool_access === false;
  if (modelLabel) modelLabel.hidden = direct || !agentSupportsCoordinatorModel;
  if (agentSidebar) agentSidebar.hidden = direct;
  if (harnessLabel) harnessLabel.hidden = direct;
  if (stepsLabel) stepsLabel.hidden = direct || !agentSupportsCoordinatorModel;
  if (quickPrompts) quickPrompts.hidden = direct;
  if (promptSuggestions) promptSuggestions.hidden = direct;
  if (clearDirectChatBtn) clearDirectChatBtn.hidden = !direct;
  if (sendMsgBtn) sendMsgBtn.textContent = direct ? "Ask mAIstr0" : "Send";
  if (agentSettingsTitle) {
    const backendName = mode === "pi" ? "Pi" : mode === "deepseek"
      ? "DeepSeek"
      : mode.replace(/[-_]+/g, " ").replace(/\b\w/g, (letter) => letter.toUpperCase());
    agentSettingsTitle.textContent = direct ? "mAIstr0 Settings" : `${backendName} Agent Settings`;
  }
  if (modelLabelText) {
    modelLabelText.textContent = direct ? "Cluster Model" : "Coordinator Model";
    if (agentModelSelect?.options.length) {
      agentModelSelect.options[0].textContent = direct
        ? "Auto (Orchestrator scheduler)"
        : "Auto (Fastest / Cluster Leader)";
    }
  }
  if (chatInput) {
    chatInput.placeholder = direct
      ? "Ask about the cluster, or enter work to dispatch as a task..."
      : "Message the orchestrator... (Enter to send, Shift+Enter for new line)";
  }
  if (direct) {
    renderDirectMessages();
    void refresh();
  }
}

export function activateDirectChat() {
  if (isSending) return;
  setActiveChatMode("direct");
  agentTabs.forEach((tab) => {
    const active = tab.dataset.agent === "direct";
    tab.classList.toggle("active", active);
    tab.setAttribute("aria-selected", String(active));
    tab.tabIndex = active ? 0 : -1;
  });
  setAgentConsoleMode("direct");
  chatInput?.focus();
}

agentTabs.forEach((tab) => {
  tab.tabIndex = tab.getAttribute("aria-selected") === "true" ? 0 : -1;
  tab.addEventListener("click", () => {
    if (tab.dataset.agent === "direct") activateDirectChat();
    else activateAgentTab(tab.dataset.agent);
  });
  tab.addEventListener("keydown", (event) => {
    const tabs = Array.from(agentTabs);
    const index = tabs.indexOf(tab);
    let nextIndex;
    if (event.key === "ArrowRight") nextIndex = (index + 1) % tabs.length;
    else if (event.key === "ArrowLeft") nextIndex = (index - 1 + tabs.length) % tabs.length;
    else if (event.key === "Home") nextIndex = 0;
    else if (event.key === "End") nextIndex = tabs.length - 1;
    else return;
    event.preventDefault();
    const next = tabs[nextIndex];
    next.focus();
    if (next.dataset.agent === "direct") activateDirectChat();
    else void activateAgentTab(next.dataset.agent);
  });
});

pairingConnectForm?.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (!pairingConnectButton || !pairingAddress || !pairingCode) return;
  pairingConnectButton.disabled = true;
  pairingStatus.textContent = "Connecting securely…";
  try {
    const node = dashboardState.pairing.targetNode;
    const joiningOrchestrator = Boolean(node?.joinOrchestrator);
    const invitation = Boolean(node?.discovered && !joiningOrchestrator);
    const endpoint = invitation
      ? `/api/discovery/${encodeURIComponent(node.id)}/pairing/invite`
      : joiningOrchestrator
        ? "/api/pairing/connect"
      : node
        ? `/api/nodes/${encodeURIComponent(node.id)}/pairing/connect`
        : "/api/pairing/connect";
    if (invitation && pairingFingerprint?.required && !/^[a-fA-F0-9]{64}$/.test(pairingFingerprint?.value.trim() || "")) {
      throw new Error("Enter the destination certificate fingerprint verified out of band.");
    }
    const result = await fetchJSON(endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(invitation
        ? { node_pin: pairingCode.value.trim(), fingerprint: pairingFingerprint?.value.trim() || "" }
        : {
            address: pairingAddress.value.trim(),
            pin: pairingCode.value.trim(),
            fingerprint: pairingFingerprint?.value.trim() || "",
            ...(joiningOrchestrator ? { orchestrator_id: node.id } : {}),
          }),
    });
    pairingCode.value = "";
    pairingStatus.textContent = invitation
      ? `Invitation sent to ${node.id}. Confirm it on the node to complete pairing.`
      : joiningOrchestrator
        ? `Connected to ${result.orchestrator_id}. Waiting for cluster registration…`
      : node
        ? `${node.id} paired with this cluster.`
      : `Paired with ${result.orchestrator_id} at ${result.orchestrator_addr}. Connecting to the cluster…`;
    if (invitation && pairingState) {
      pairingState.textContent = `Invitation sent to ${node.id}; waiting for confirmation on that node.`;
    }
    dashboardState.pairing.targetNode = null;
    pairingConnectDialog?.close();
    await loadPairingStatus();
    await refresh();
  } catch (err) {
    pairingStatus.textContent = `Pairing failed: ${err.message}`;
  } finally {
    pairingConnectButton.disabled = false;
  }
});
