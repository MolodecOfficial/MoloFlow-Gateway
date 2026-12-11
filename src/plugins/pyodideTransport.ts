// src/plugins/pyodideTransport.ts
export {
    PYODIDE_NATIVE_PACKAGES,
    WASM_BRIDGED_PACKAGES,
    STDLIB_IGNORED,
    normalizePkgName,
    computeDepsHash,
    getPyodideLockfilePackages,
    getPyodidePythonVersion,
    clearPyodideResolverCaches,
    resolvePyodideDeps,
    type ResolvedWheel,
} from './pyodide/pypiResolver.js'

export {
    abortBotHttpRequests,
    closeBotWebSockets,
    attachNodeNetworkBridges,
} from './pyodide/nodeBridges.js'

export { AIOHTTP_WASM_TRANSPORT_PY } from './pyodide/aiohttpBridgeSource.js'