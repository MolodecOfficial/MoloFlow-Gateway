// src/plugins/pyodideTransport.ts
// Единая точка экспорта компонентов Pyodide-транспорта
export {
    PYODIDE_NATIVE_PACKAGES,
    WASM_BRIDGED_PACKAGES,
    STDLIB_IGNORED,
    normalizePkgName,
    computeDepsHash,
    getPyodideLockfilePackages,
    clearPyodideResolverCaches,
    resolvePyodideDeps,
    type ResolvedWheel,
} from './pyodide/pypiResolver.js'

export {
    closeBotWebSockets,
    attachNodeNetworkBridges,
} from './pyodide/nodeBridges.js'

export { AIOHTTP_WASM_TRANSPORT_PY } from './pyodide/aiohttpBridgeSource.js'
