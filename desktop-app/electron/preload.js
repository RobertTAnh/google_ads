const { contextBridge, ipcRenderer } = require("electron");

contextBridge.exposeInMainWorld("adsDesk", {
  getState: () => ipcRenderer.invoke("get-state"),
  saveSettings: (patch) => ipcRenderer.invoke("save-settings", patch),
  setOpenAtLogin: (enabled) => ipcRenderer.invoke("set-open-at-login", enabled),
  testConnection: () => ipcRenderer.invoke("test-connection"),
  syncCidMcc: () => ipcRenderer.invoke("sync-cid-mcc"),
  addAccount: (cid) => ipcRenderer.invoke("add-account", cid),
  removeAccount: (cid) => ipcRenderer.invoke("remove-account", cid),
  renameAccount: (customerId, name) => ipcRenderer.invoke("rename-account", { customerId, name }),
  setAccountAlias: (row) => ipcRenderer.invoke("set-account-alias", row),
  upsertAccount: (row) => ipcRenderer.invoke("upsert-account", row),
  setAccountOption: (customerId, patch) => ipcRenderer.invoke("set-account-option", { customerId, ...patch }),
  listRecommendationAutoDismiss: (customerId) =>
    ipcRenderer.invoke("list-recommendation-auto-dismiss", { customerId }),
  dismissRecommendations: (customerId, opts) =>
    ipcRenderer.invoke("dismiss-recommendations", { customerId, ...(opts || {}) }),
  setAccountFollow: (row) => ipcRenderer.invoke("set-account-follow", row),
  fetchOverview: (dateFilter) => ipcRenderer.invoke("fetch-overview", { dateFilter }),
  fetchOptimizationScores: () => ipcRenderer.invoke("fetch-optimization-scores"),
  fetchMetrics: (kind, customerId, dateFilter) =>
    ipcRenderer.invoke("fetch-metrics", { kind, customerId, dateFilter }),
});
