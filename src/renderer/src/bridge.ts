import type { UnlistenFn } from '@tauri-apps/api/event'
import { invoke } from '@tauri-apps/api/core'
import { listen } from '@tauri-apps/api/event'
import { getCurrentWindow } from '@tauri-apps/api/window'
import type {
  AppSettings,
  DownloadUpdate,
  FinishedDownload,
  InitialState,
  MagnetCheckStatus,
  NetworkInterfaceInfo,
  PendingLink,
  ProbeResult,
  StartDownloadRequest,
  TelegramAuthState,
  TelegramCredentials,
  TelegramMediaPage,
  TorrentFileEntry,
  TorrentTrackersResult,
  UpdateState,
  UsenetServer,
  UsenetServerInput
} from '@shared/types'

export type Platform = 'darwin' | 'win32' | 'linux'

function detectPlatform(): Platform {
  const nav = navigator.platform.toLowerCase()
  const ua = navigator.userAgent.toLowerCase()
  if (nav.includes('mac') || ua.includes('mac os')) return 'darwin'
  if (nav.includes('win') || ua.includes('windows')) return 'win32'
  return 'linux'
}

function subscribe<T>(eventName: string, handler: (payload: T) => void): () => void {
  let active = true
  let unlisten: UnlistenFn | null = null
  void listen<T>(eventName, (event) => {
    if (active) handler(event.payload)
  }).then((fn) => {
    if (active) {
      unlisten = fn
    } else {
      fn()
    }
  })
  return () => {
    active = false
    unlisten?.()
  }
}

export interface VelocityApi {
  platform: Platform
  initialState: InitialState
  probeUrl: (url: string) => Promise<ProbeResult>
  chooseDownloadFile: () => Promise<string | null>
  chooseDestinationFolder: (defaultPath?: string) => Promise<string | null>
  freeSpace: (dir: string) => Promise<number | null>
  deviceBindingSupported: () => Promise<boolean>
  startDownload: (request: StartDownloadRequest, linkId?: string) => Promise<string>
  pauseDownload: (id: string) => Promise<void>
  resumeDownload: (id: string) => Promise<DownloadUpdate | null>
  resumeFromLink: (linkId: string, downloadId: string) => Promise<void>
  relinkDownload: (id: string, link: string, options?: { force?: boolean }) => Promise<void>
  startNext: (id: string) => Promise<void>
  moveInQueue: (id: string, delta: number) => Promise<void>
  removeDownload: (id: string, options?: { trashFile?: boolean }) => Promise<void>
  clearHistory: () => Promise<void>
  openDownload: (id: string) => Promise<boolean>
  revealDownload: (id: string) => Promise<boolean>
  setDownloadNetwork: (id: string, networkId: string, enabled: boolean) => Promise<void>
  listDownloads: () => Promise<DownloadUpdate[]>
  listHistory: () => Promise<FinishedDownload[]>
  listInterfaces: () => Promise<NetworkInterfaceInfo[]>
  networkUsage: () => Promise<Record<string, number>>
  resetNetworkUsage: (networkId: string) => Promise<void>
  updateSettings: (patch: AppSettings) => Promise<void>
  openNetworkSettings: () => Promise<void>
  readClipboardText: () => Promise<string>
  pendingLinks: () => Promise<PendingLink[]>
  dismissLink: (id: string) => Promise<void>
  torrentFiles: (id: string) => Promise<TorrentFileEntry[]>
  chooseTorrentFiles: (id: string, selected: number[]) => Promise<void>
  torrentTrackers: (id: string) => Promise<TorrentTrackersResult>
  addTorrentTrackers: (id: string, trackers: string[]) => Promise<TorrentTrackersResult>
  usenetServer: () => Promise<UsenetServer | null>
  saveUsenetServer: (input: UsenetServerInput | null) => Promise<UsenetServer>
  saveUsenetBackup: (input: UsenetServerInput | null) => Promise<UsenetServer>
  testUsenetServer: (input: UsenetServerInput, backup?: boolean) => Promise<void>
  telegramState: () => Promise<TelegramAuthState>
  telegramStartLogin: (creds: TelegramCredentials) => Promise<void>
  telegramStartQrLogin: () => Promise<void>
  telegramSubmitCode: (code: string) => Promise<void>
  telegramSubmitPassword: (password: string) => Promise<void>
  telegramLogout: () => Promise<void>
  telegramListMedia: (olderThan?: number) => Promise<TelegramMediaPage>
  updateState: () => Promise<UpdateState>
  setAutoUpdate: (enabled: boolean) => Promise<void>
  checkForUpdates: () => Promise<void>
  downloadUpdate: () => Promise<void>
  restartToUpdate: () => Promise<void>
  onDownloadUpdated: (cb: (update: DownloadUpdate) => void) => () => void
  onHistoryChanged: (cb: () => void) => () => void
  onNetworksChanged: (cb: (interfaces: NetworkInterfaceInfo[]) => void) => () => void
  onLinkReceived: (cb: (link: PendingLink) => void) => () => void
  onMagnetCheckStatus: (cb: (status: MagnetCheckStatus) => void) => () => void
  onTelegramAuth: (cb: (state: TelegramAuthState) => void) => () => void
  onUpdateState: (cb: (state: UpdateState) => void) => () => void
  pathForFile: (file: File) => string
  openExternalUrl: (url: string) => Promise<void>
  minimizeWindow: () => Promise<void>
  toggleMaximizeWindow: () => Promise<boolean>
  isWindowMaximized: () => Promise<boolean>
  closeWindow: () => Promise<void>
}

let cachedInitialState: InitialState | null = null

export async function initVelocityBridge(): Promise<VelocityApi> {
  if (typeof window !== 'undefined' && window.velocity) {
    return window.velocity
  }
  const initialState =
    cachedInitialState ?? (await invoke<InitialState>('get_initial_state'))
  cachedInitialState = initialState
  const platform = detectPlatform()

  const api: VelocityApi = {
    platform,
    initialState,
    probeUrl: (url) => invoke<ProbeResult>('probe', { url }),
    chooseDownloadFile: () => invoke<string | null>('choose_download_file'),
    chooseDestinationFolder: (defaultPath) =>
      invoke<string | null>('pick_directory', { defaultPath }),
    freeSpace: (dir) => invoke<number | null>('free_space', { dir }),
    deviceBindingSupported: () => invoke<boolean>('device_binding_supported'),
    startDownload: (request, linkId) => invoke<string>('start_download', { request, linkId }),
    pauseDownload: (id) => invoke<void>('pause_download', { id }),
    resumeDownload: (id) => invoke<DownloadUpdate | null>('resume_download', { id }),
    resumeFromLink: (linkId, downloadId) =>
      invoke<void>('resume_from_link', { linkId, downloadId }),
    relinkDownload: (id, link, options) =>
      invoke<void>('relink_download', { id, link, force: options?.force }),
    startNext: (id) => invoke<void>('start_next', { id }),
    moveInQueue: (id, delta) => invoke<void>('move_in_queue', { id, delta }),
    removeDownload: (id, options) =>
      invoke<void>('remove_download', { id, trashFile: options?.trashFile }),
    clearHistory: () => invoke<void>('clear_history'),
    openDownload: (id) => invoke<boolean>('open_download', { id }),
    revealDownload: (id) => invoke<boolean>('reveal_download', { id }),
    setDownloadNetwork: (id, networkId, enabled) =>
      invoke<void>('set_download_network', { id, networkId, enabled }),
    listDownloads: () => invoke<DownloadUpdate[]>('list_downloads'),
    listHistory: () => invoke<FinishedDownload[]>('list_history'),
    listInterfaces: () => invoke<NetworkInterfaceInfo[]>('list_interfaces'),
    networkUsage: () => invoke<Record<string, number>>('get_data_usage'),
    resetNetworkUsage: (networkId) =>
      invoke<void>('reset_network_data_usage', { networkId }),
    updateSettings: (patch) => invoke<void>('update_settings', { patch }),
    openNetworkSettings: () => invoke<void>('open_network_settings'),
    readClipboardText: () => invoke<string>('read_clipboard_text'),
    pendingLinks: () => invoke<PendingLink[]>('pending_links'),
    dismissLink: (id) => invoke<void>('dismiss_pending_link', { id }),
    torrentFiles: (id) => invoke<TorrentFileEntry[]>('torrent_files', { id }),
    chooseTorrentFiles: (id, selected) =>
      invoke<void>('choose_torrent_files', { id, selected }),
    torrentTrackers: (id) => invoke<TorrentTrackersResult>('torrent_trackers', { id }),
    addTorrentTrackers: (id, trackers) =>
      invoke<TorrentTrackersResult>('add_torrent_trackers', { id, trackers }),
    usenetServer: () => invoke<UsenetServer | null>('get_usenet_server'),
    saveUsenetServer: (input) =>
      invoke<UsenetServer>('set_usenet_server', { input }),
    saveUsenetBackup: (input) =>
      invoke<UsenetServer>('set_usenet_backup', { input }),
    testUsenetServer: (input, backup) =>
      invoke<void>('test_usenet_server', { input, backup }),
    telegramState: () => invoke<TelegramAuthState>('get_telegram_auth_state'),
    telegramStartLogin: async (creds) => {
      if (Number.isFinite(creds.apiId) && creds.apiId > 0 && creds.apiHash.trim() !== '') {
        await invoke('set_telegram_credentials', { creds })
      }
      await invoke('send_telegram_code', { phone: creds.phone })
    },
    telegramStartQrLogin: async () => {
      await invoke('start_telegram_qr_login')
    },
    telegramSubmitCode: async (code) => {
      await invoke('submit_telegram_code', { code })
    },
    telegramSubmitPassword: async (password) => {
      await invoke('submit_telegram_password', { password })
    },
    telegramLogout: async () => {
      await invoke('sign_out_telegram')
    },
    telegramListMedia: (olderThan) =>
      invoke<TelegramMediaPage>('list_telegram_media', { offsetId: olderThan }),
    updateState: () => invoke<UpdateState>('get_update_state'),
    setAutoUpdate: (enabled) => invoke<void>('set_auto_update', { enabled }),
    checkForUpdates: async () => {
      await invoke('check_for_updates')
    },
    downloadUpdate: () => invoke<void>('download_update'),
    restartToUpdate: () => invoke<void>('restart_to_update'),
    onDownloadUpdated: (cb) =>
      subscribe<DownloadUpdate | DownloadUpdate[]>('downloads:update', (payload) => {
        if (Array.isArray(payload)) {
          for (const item of payload) cb(item)
        } else {
          cb(payload)
        }
      }),
    onHistoryChanged: (cb) => subscribe<void>('history:changed', () => cb()),
    onNetworksChanged: (cb) =>
      subscribe<NetworkInterfaceInfo[]>('networks:changed', cb),
    onLinkReceived: (cb) => subscribe<PendingLink>('links:opened', cb),
    onMagnetCheckStatus: (cb) => subscribe<MagnetCheckStatus>('magnet:check', cb),
    onTelegramAuth: (cb) => subscribe<TelegramAuthState>('telegram:auth', cb),
    onUpdateState: (cb) => subscribe<UpdateState>('updates:state', cb),
    pathForFile: (file) => (file as File & { path?: string }).path ?? '',
    openExternalUrl: (url) => invoke<void>('open_external_url', { url }),
    minimizeWindow: () => getCurrentWindow().minimize(),
    toggleMaximizeWindow: async () => {
      await getCurrentWindow().toggleMaximize()
      return getCurrentWindow().isMaximized()
    },
    isWindowMaximized: () => getCurrentWindow().isMaximized(),
    closeWindow: () => getCurrentWindow().close()
  }

  window.velocity = api
  return api
}
