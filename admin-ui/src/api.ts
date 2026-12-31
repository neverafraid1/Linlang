// Linlang API 客户端
import type {
  BackgroundTriggerResponse,
  SystemHealthReport,
  BackupFile,
  BackupListResponse,
  BackupStatus,
  CloudDriveConfigView,
  CloudDrivePathMapping,
  CloudDriveTestResult,
  CoverBatchGenerateRequest,
  CoverBatchGenerateResponse,
  CoverFontInfoDto,
  CoverFontUploadResponse,
  CoverGenerateRequest,
  CoverGenerateResponse,
  CoverGeneratorConfigResponse,
  CoverPreviewRequest,
  CreateExternalListRequest,
  DirectLinkCacheClearResult,
  DirectLinkConfigView,
  DirectLinkLogEntry,
  DirectLinkTestRequest,
  DirectLinkTestResult,
  PosterizarrConfigView,
  UpdatePosterizarrConfigPayload,
  PosterizarrTestRequest,
  PosterizarrTestResult,
  PosterizarrLogEntry,
  EmbyImportAccepted,
  EmbyImportJob,
  EmbyMigrationPreview,
  EmbyMigrationPreviewRequest,
  EmbyMigrationRequest,
  EnhancementGlobalConfig,
  EnhancementsPayload,
  ExternalListDto,
  ExternalListListResponse,
  ExternalListPresetsResponse,
  ExternalListOutputModeDto,
  ExternalListPresetDto,
  ExternalListProviderDto,
  ExternalListSyncResponse,
  IdentificationPreview,
  MetadataIssuePage,
  MetadataIssueQuery,
  MetadataProviderSettings,
  MetadataRetryRequest,
  MetadataRetryResult,
  PlaybackHistoryEntry,
  PlaybackHistoryPage,
  PlaybackHistoryQuery,
  PlaybackStatsCleanupRequest,
  PlaybackStatsCleanupResult,
  PlaybackStatsSettings,
  PlaybackStatsSummary,
  PlaybackStatsSummaryQuery,
  ScrobbleDeviceCodeStart,
  ScrobbleDevicePollResult,
  ScrobbleExportReport,
  ScrobbleImportQuery,
  ScrobbleImportReport,
  ScrobbleLogEntry,
  ScrobbleOptionsPayload,
  ScrobbleProviderId,
  ScrobbleStatus,
  SmartCollectionSyncResponse,
  UpdateCloudDriveConfigPayload,
  UpdateCoverGeneratorConfigRequest,
  UpdateDirectLinkConfigPayload,
  UpdateEnhancementsRequest,
  UpdateExternalListRequest,
  UpdateMetadataProviderSettingsPayload,
  UpdatePlaybackStatsSettingsPayload,
  UploadedBackup,
  UpsertVirtualLibraryRequest,
  UserNotificationInfo,
  VirtualHdrFilterDto,
  VirtualLibraryConfigDto,
  VirtualLibraryDto,
  VirtualLibraryListResponse,
  VirtualLibraryTemplatesResponse,
  VirtualLibraryModeDto,
  VirtualLibraryPreviewRequest,
  VirtualLibraryPreviewResponse,
  VirtualLibraryTemplateDto,
  VirtualOutputModeDto,
  VirtualRandomPickEveryDto,
  VirtualResolutionFilterDto,
  VirtualWatchedFilterDto,
  WebhookDeliveryRecord,
  WebhookTestResult,
} from './api/generated'
import { watchSocket } from './lib/socket.js'
import { encodePathSegment } from './lib/urls.js'
import { identityKeys, readIdentity, safeStorage, storeIdentity, type Identity } from './lib/storage.js'
import { ApiError, invalidSession, NetworkError, responseError } from './lib/httpError.js'
import { buildSubtitleUploadPayload } from './lib/subtitleUpload.js'
import { clearViewCache } from './lib/viewCache.js'
import type { LibraryOptions } from './types/library'

export type * from './api/generated'

// The endpoint accepts a sparse Global patch, unlike the generated response shape.
export type EnhancementsPatch = Omit<UpdateEnhancementsRequest, 'Global'> & {
  Global?: Partial<EnhancementGlobalConfig>
}

const BASE = ''  // 相对路径，生产环境和开发代理都能用

export interface CachedUserSummary {
  id: string
  name: string
  isAdmin: boolean
}

export function userSummary(user: Pick<User, 'Id' | 'Name' | 'Policy'>): CachedUserSummary {
  return { id: user.Id, name: user.Name, isAdmin: user.Policy?.IsAdministrator === true }
}

export function imageUrl(path: string): string {
  if (!/^\/(Items|Users|Images)\//.test(path)) throw new Error('图片必须使用站内地址')
  if (!checkIdentity() || !identity) return path
  const [base, query] = path.split('?')
  const params = new URLSearchParams(query)
  params.set('api_key', identity.token)
  return `${base}?${params}`
}

export function remoteImageUrl(url?: string | null) {
  return url?.trim() ? imageUrl(`/Images/Remote${queryString({ ImageUrl: url })}`) : null
}

export interface PlaybackTrackPreferences {
  AudioLanguageOrder: string[]
  SubtitleLanguageOrder: string[]
  SubtitleMode: string
  PreferExternalSubtitles: boolean
  PreferAssSubtitles: boolean
  PreferTextSubtitles: boolean
}

export interface UserConfiguration {
  AudioLanguagePreference?: string
  PlayDefaultAudioTrack: boolean
  SubtitleLanguagePreference?: string
  DisplayMissingEpisodes: boolean
  SubtitleMode: string
  HidePlayedInLatest: boolean
  RememberAudioSelections: boolean
  RememberSubtitleSelections: boolean
  EnableNextEpisodeAutoPlay: boolean
  ResumeRewindSeconds: number
  IntroSkipMode: string
  EnableLocalPassword: boolean
  OrderedViews?: string[]
  MyMediaExcludes?: string[]
  LinlangAudioLanguageOrder?: string[] | null
  LinlangSubtitleLanguageOrder?: string[] | null
  LinlangPreferExternalSubtitles?: boolean | null
  LinlangPreferAssSubtitles?: boolean | null
  LinlangPreferTextSubtitles?: boolean | null
  LinlangCustomSubtitleMode?: boolean | null
}

export interface UserPolicy {
  IsAdministrator: boolean
  IsHidden: boolean
  IsHiddenRemotely: boolean
  IsDisabled: boolean
  EnableUserPreferenceAccess: boolean
  EnableRemoteControlOfOtherUsers: boolean
  EnableSharedDeviceControl: boolean
  EnableRemoteAccess: boolean
  EnableMediaPlayback: boolean
  EnableAudioPlaybackTranscoding: boolean
  EnableVideoPlaybackTranscoding: boolean
  EnablePlaybackRemuxing: boolean
  EnableContentDeletion: boolean
  EnableContentDownloading: boolean
  EnableSubtitleDownloading: boolean
  EnableSubtitleManagement: boolean
  EnableSyncTranscoding: boolean
  EnableMediaConversion: boolean
  SimultaneousStreamLimit: number
  MaxParentalRating?: number | null
  BlockedTags?: string[]
  IsTagBlockingModeInclusive?: boolean
  BlockUnratedItems?: boolean | string[]
  EnableAllDevices: boolean
  EnabledDevices?: string[]
  EnableAllChannels: boolean
  EnableAllFolders: boolean
  EnabledFolders?: (string | number)[]
  BlockedFolders?: string[] | null
  InvalidLoginAttemptCount: number
  EnablePublicSharing: boolean
  RemoteClientBitrateLimit: number
}

export type UserCopyOption = 'Libraries' | 'ParentalControl' | 'Playback'

export interface UserPermissionCopy {
  userId: string
  options: UserCopyOption[]
}

export interface ParentalRatingOption {
  Name: string
  Value: number
}

export interface User {
  Id: string
  Name: string
  ServerId?: string
  Prefix?: string
  DateCreated?: string
  HasPassword: boolean
  HasConfiguredPassword: boolean
  LastLoginDate?: string
  LastActivityDate?: string
  PrimaryImageTag?: string
  PrimaryImageAspectRatio?: number
  Configuration?: UserConfiguration
  Policy?: UserPolicy
}

export interface SystemInfo {
  ServerName: string
  Version: string
  Id: string
  OperatingSystem: string
  StartupWizardCompleted: boolean
  LocalAddress?: string
  LocalAddresses?: string[]
  WanAddress?: string
  HasUpdateAvailable?: boolean
  OperatingSystemDisplayName?: string
  CanSelfRestart?: boolean
}

export function formatVersionBadge(version: string): string {
  const normalized = version.trim().replace(/^v+/i, '')
  return normalized ? `v${normalized}` : ''
}

export interface CloudDrivePathMappings {
  Mappings: CloudDrivePathMapping[]
  Error?: string
}

interface NotificationTypeInfo {
  Id: string
  Name: string
  Enabled: boolean
  CategoryId: string
  CategoryName: string
}

export interface NotificationCategoryInfo {
  Id: string
  Name: string
  Events: NotificationTypeInfo[]
}

interface NotificationSamplePart {
  ContentType: string
  Name?: string
  Body: string
}

export interface NotificationSampleInfo {
  ContentType: string
  Parts: NotificationSamplePart[]
}

export interface CloudDriveInfo {
  PluginVersion: string
  ServerKind: string
  CloudDriveUrl: string
  Connected: boolean
  Authenticated: boolean
  CloudDriveVersion: string
  AccountName: string
  Error?: string
}

export interface CloudDriveMonitorStatus {
  Enabled: boolean
  Running: boolean
  Connected: boolean
  ChangesReceived: number
  PathsReported: number
  LastChangeUtc?: string
  LastError?: string
  Recent: string[]
}

export interface CloudDrivePrefetchStatus {
  Enabled: boolean
  Running: boolean
  HeadMegabytes: number
  Starts: number
  NextFileHints: number
  ReadersClosed: number
  DirectSkips: number
  DirectPaths: number
  LastError?: string
  Recent: string[]
}

interface InitialSetupStatus {
  NeedsInitialAdmin: boolean
}

export type VirtualLibraryMode = VirtualLibraryModeDto
export type VirtualOutputMode = VirtualOutputModeDto
export type VirtualResolutionFilter = VirtualResolutionFilterDto
export type VirtualHdrFilter = VirtualHdrFilterDto
export type VirtualWatchedFilter = VirtualWatchedFilterDto
export type VirtualRandomPickEvery = VirtualRandomPickEveryDto
export type VirtualLibraryConfig = VirtualLibraryConfigDto
export type VirtualLibrary = VirtualLibraryDto
export type VirtualLibraryTemplate = VirtualLibraryTemplateDto
export type ExternalListProvider = ExternalListProviderDto
export type ExternalListOutputMode = ExternalListOutputModeDto
export type ExternalList = ExternalListDto
export type ExternalListPreset = ExternalListPresetDto
export type CoverGeneratorApiAdapter = typeof api.coverGenerator

export interface ImageEntry {
  ImageType: string
  ImageIndex?: number
  Width?: number
  Height?: number
}

export interface RemoteImage {
  Url: string
  ThumbnailUrl?: string
  Type: string
  ProviderName?: string
  Width?: number
  Height?: number
  Language?: string
  CommunityRating?: number
}

export interface RemoteSearchResult {
  Name: string
  ProductionYear?: number | null
  ImageUrl?: string
  Overview?: string
  SearchProviderName?: string
  ProviderIds: Record<string, string>
}

export interface Library {
  Id: string
  Guid?: string
  Name: string
  CollectionType: string
  Locations: string[]
  ItemId?: string
  PrimaryImageItemId?: string | null
  PrimaryImageTag?: string | null
  LibraryOptions?: LibraryOptions
  IsVirtual?: boolean
  VirtualLibraryConfig?: VirtualLibraryConfig
}

interface LibraryDisplayPreferences {
  Items: Library[]
  OrderedViews: string[]
  DisplayOrder?: string[]
}

export interface MediaPathInfo {
  Path: string
  NetworkPath?: string
  Username?: string
  Password?: string
}

interface PlayState {
  CanSeek: boolean
  IsPaused: boolean
  IsMuted: boolean
  RepeatMode: string
  PositionTicks?: number
}

interface NowPlayingItem {
  Name: string
  Type: string
  Id?: string
  SeriesName?: string
  SeasonName?: string
  RunTimeTicks?: number
  ProductionYear?: number
}

interface UserData {
  PlaybackPositionTicks?: number
  PlayCount?: number
  IsFavorite?: boolean
  Played?: boolean
  PlayedPercentage?: number
  LastPlayedDate?: string
}

interface MediaStreamInfo {
  Type?: string
  Codec?: string
  Language?: string
  Width?: number
  Height?: number
  Channels?: number
  SampleRate?: number
  AverageFrameRate?: number
  IsDefault?: boolean
  IsExternal?: boolean
  Index?: number
  Title?: string
}

export interface BaseItem {
  Id: string
  Name: string
  Type: string
  CanDelete?: boolean
  LinlangIsPrivateCollection?: boolean
  OriginalTitle?: string
  SortName?: string
  Tags?: string[]
  LockData?: boolean
  LockedFields?: string[]
  IsFolder?: boolean
  CollectionType?: string
  ParentId?: string
  SeriesId?: string
  SeriesName?: string
  SeasonName?: string
  IndexNumber?: number
  ParentIndexNumber?: number
  DateModified?: string
  ProductionYear?: number
  PremiereDate?: string
  Overview?: string
  Tagline?: string
  TagLine?: string
  Taglines?: string[]
  OfficialRating?: string
  CommunityRating?: number
  RunTimeTicks?: number
  ImageTags?: Record<string, string>
  BackdropImageTags?: string[]
  ParentBackdropImageTags?: string[]
  ParentBackdropItemId?: string
  PrimaryImageItemId?: string
  PrimaryImageTag?: string
  SeriesPrimaryImageTag?: string
  SeriesPrimaryImageItemId?: string
  UserData?: UserData
  Genres?: string[]
  Studios?: Array<{ Name: string }>
  People?: Array<{ Name: string; Role?: string; Type?: string }>
  ProviderIds?: Record<string, string>
  MediaSources?: unknown[]
  MediaStreams?: MediaStreamInfo[]
  Path?: string
  Container?: string
  Width?: number
  Height?: number
  Size?: number
  ChildCount?: number
  RecursiveItemCount?: number
  EndDate?: string
  Status?: string
  PlaylistItemId?: string
}

export type ItemMetadataUpdate = Partial<Pick<BaseItem,
  | 'Name' | 'OriginalTitle' | 'SortName' | 'OfficialRating' | 'Tagline' | 'Taglines'
  | 'Overview' | 'Genres' | 'Tags' | 'ProviderIds' | 'LockData' | 'LockedFields'
>> & {
  ProductionYear?: number | null
  CommunityRating?: number | null
}

// Remote catalogue rows have no local media ID or playback source.
export interface VirtualEpisode {
  Type: 'Episode'
  LocationType: 'Virtual'
  SeriesId: string
  ParentIndexNumber: number
  IndexNumber: number
  PremiereDate: string
  Name?: string
  Overview?: string
}

interface QueryResult<T> {
  Items: T[]
  TotalRecordCount: number
}

export interface Session {
  Id: string
  UserId?: string
  UserName?: string
  Client?: string
  DeviceName?: string
  DeviceId?: string
  ApplicationVersion?: string
  LastActivityDate: string
  RemoteEndPoint?: string
  Protocol?: string
  PlayableMediaTypes?: string[]
  ServerId?: string
  InternalDeviceId?: number
  SupportedCommands?: string[]
  SupportsRemoteControl?: boolean
  AdditionalUsers?: unknown[]
  PlayState?: PlayState
  NowPlayingItem?: NowPlayingItem
}

export interface ScheduledTask {
  Id: string
  Key?: string
  Name: string
  Description?: string
  Category?: string
  IsHidden?: boolean
  State: 'Idle' | 'Running' | 'Cancelling'
  CurrentProgressPercentage?: number
  LastExecutionResult?: {
    Status: string
    StartTimeUtc: string
    EndTimeUtc: string
    ErrorMessage?: string
    Name?: string
    Key?: string
    Id?: string
  }
  Triggers?: Array<{
    Type: string
    IntervalTicks?: number
    TimeOfDayTicks?: number
    DayOfWeek?: string
    MaxRuntimeTicks?: number | null
  }>
}

export interface LogFile {
  Name: string
  Size: number
  DateCreated: string | null
  DateModified: string | null
}

export interface Playlist {
  Id: string
  Name: string
  UserId?: string
  MediaType?: string
}

export interface ApiKey {
  Id?: number
  AccessToken: string
  AppName: string
  AppVersion?: string
  DeviceName?: string
  UserId?: number | string
  DateCreated: string
  DateLastActivity?: string
  IsActive?: boolean
  UserName?: string
}

export interface Device {
  Id: string
  Name: string
  ReportedDeviceId?: string
  LastUserName?: string
  AppName?: string
  AppVersion?: string
  LastUserId?: string
  DateLastActivity?: string
  IconUrl?: string
  IpAddress?: string
}

export interface ActivityEntry {
  Id: number
  Name: string
  Overview?: string
  ShortOverview?: string
  Type: string
  UserId?: string
  UserName?: string
  Date: string
  Severity: string
}

export interface RemoteSubtitle {
  Id: string
  ProviderName: string
  Name: string
  Format: string
  Language?: string
  Comment?: string
  CommunityRating?: number
  DownloadCount?: number
  IsPerfectMatch?: boolean
  IsForced?: boolean
  IsHearingImpaired?: boolean
}

// 设置页会把 /Linlang/MetadataProviders 的字段合并到 /System/Configuration 的响应中。
export interface ServerConfiguration extends Partial<MetadataProviderSettings> {
  ServerName: string
  EnableUPnP?: boolean
  PublicPort?: number
  HttpServerPortNumber?: number
  EnableHttps?: boolean
  EnableRemoteAccess?: boolean
  PreferredMetadataLanguage?: string
  MetadataCountryCode?: string
  UICulture?: string
  LogLevel?: string
  LogFileRetentionDays?: number
  CachePath?: string
  LoginDisclaimer?: string
  CustomCss?: string
  ProxyHeaderMode?: string
  LocalNetworkSubnets?: string[]
  LocalNetworkAddresses?: string[]
  RemoteIPFilter?: string[]
  RemoteClientBitrateLimit?: number
  LibraryMonitorDelaySeconds?: number
  SimultaneousStreamLimit?: number
  MaxConcurrentTranscodes?: number
  ImageRenderConcurrency?: number
  ItemDetailCacheLimit?: number
  ItemDtoConcurrency?: number
  PasswordVerificationConcurrency?: number
  DatabaseMaxConnections?: number
  ActiveDatabaseMaxConnections?: number
  DatabaseMaxConnectionsEnvOverride?: boolean
  HardwareAcceleration?: string
  EnableHardwareEncoding?: boolean
  AllowHwTranscodeSoftwareFallback?: boolean
  EnableSubtitleExtraction?: boolean
  EnableOnTheFlyAttachmentExtraction?: boolean
  PlaybackTrackPreferences?: PlaybackTrackPreferences
  EnableLanDiscovery?: boolean
  LanDiscoveryAdvertiseUrl?: string
  ScanDeleteProtectMinItems?: number
  ScanDeleteProtectMaxRatioPercent?: number
  SortRemoveWords?: string[]
  EnableCaseSensitiveItemIds?: boolean
  DownloadImagesInAdvance?: boolean
  SaveLocalMetadata?: boolean
  [key: string]: unknown
}

export interface LocalizationOption {
  Name: string
  Value: string
}

export interface LocalizationCountry {
  Name: string
  DisplayName?: string
  EnglishName?: string
  TwoLetterISORegionName?: string
  ThreeLetterISORegionName?: string
}

export interface ItemCounts {
  MovieCount?: number
  SeriesCount?: number
  EpisodeCount?: number
  ArtistCount?: number
  ProgramCount?: number
  TrailerCount?: number
  SongCount?: number
  AlbumCount?: number
  MusicVideoCount?: number
  BoxSetCount?: number
  BookCount?: number
  ItemCount?: number
}

function getOrCreateDeviceId(): string {
  const storageKey = 'linlang-admin-device-id'
  let deviceId = safeStorage.getItem(storageKey)
  if (!deviceId) {
    deviceId = typeof globalThis.crypto?.randomUUID === 'function'
      ? globalThis.crypto.randomUUID()
      : `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`
    safeStorage.setItem(storageKey, deviceId)
  }
  return deviceId
}

export interface AdminWsEvent {
  MessageType: string
  Data?: Record<string, unknown>
  MessageId?: string
}

type AdminEventListener = (event: AdminWsEvent) => void

const adminEventListeners = new Set<AdminEventListener>()
let adminWs: ReturnType<typeof watchSocket> | undefined
let adminWsIdleCloseTimer: number | undefined

function socketNotice(reason = '') {
  window.dispatchEvent(new CustomEvent('linlang:socket', { detail: reason }))
}

function closeAdminEventsSocket() {
  if (adminWsIdleCloseTimer !== undefined) window.clearTimeout(adminWsIdleCloseTimer)
  adminWsIdleCloseTimer = undefined
  adminWs?.stop()
  adminWs = undefined
}

export function retryAdminEvents() {
  adminWs?.retry()
}

export function subscribeAdminEvents(listener: AdminEventListener): () => void {
  adminEventListeners.add(listener)
  window.clearTimeout(adminWsIdleCloseTimer)
  adminWsIdleCloseTimer = undefined
  if (!adminWs && checkIdentity() && identity?.token) {
    adminWs = watchSocket({
      url: () => socketUrl('/socket', { deviceId: getOrCreateDeviceId() }),
      probe: () => api.getUser(currentUserId()),
      state: (status, reason) => socketNotice(status === 'paused' ? reason : ''),
      opened: reconnect => {
        if (reconnect) adminEventListeners.forEach(fn => fn({ MessageType: 'AdminEventsReconnected' }))
      },
      message: data => {
        let event: AdminWsEvent
        try { event = JSON.parse(data) } catch { return }
        if (typeof event?.MessageType === 'string') adminEventListeners.forEach(fn => fn(event))
      },
    })
  }
  return () => {
    adminEventListeners.delete(listener)
    if (!adminEventListeners.size) {
      adminWsIdleCloseTimer = window.setTimeout(() => {
        if (!adminEventListeners.size) {
          closeAdminEventsSocket()
          socketNotice()
        }
      }, 300)
    }
  }
}

let authGeneration = 0
let identity: Identity | null | undefined
let persisted: string
let detached = false
let summary: CachedUserSummary | null = null

function resetSession() {
  authGeneration++
  closeAdminEventsSocket()
  adminEventListeners.clear()
  clearViewCache()
  summary = null
  identity = null
}

function checkIdentity() {
  if (detached) return false
  const stored = readIdentity()
  if (identity === undefined) {
    identity = stored
    persisted = JSON.stringify(stored)
  } else if (persisted !== JSON.stringify(stored)) {
    // Never adopt new credentials while an old component or continuation
    // could still issue a write. Only a fresh document can use the new login.
    detached = true
    resetSession()
    if (typeof window !== 'undefined') {
      window.dispatchEvent(new Event('linlang:session-ended'))
      window.location.replace('/web/')
    }
    return false
  }
  return true
}

export function watchIdentity() {
  checkIdentity()
  window.addEventListener('storage', event => {
    if (event.key === null || identityKeys.includes(event.key)) checkIdentity()
  })
  window.addEventListener('pageshow', checkIdentity)
  document.addEventListener('visibilitychange', checkIdentity)
}

function assertCurrent(generation = authGeneration) {
  if (!checkIdentity() || generation !== authGeneration) throw new DOMException('登录身份已变更', 'AbortError')
}

// Bind multi-request actions to the initiating login, including same-user logins.
export function captureSession() {
  assertCurrent()
  const generation = authGeneration
  return () => checkIdentity() && generation === authGeneration
}

function changeIdentity(next: Identity | null) {
  resetSession()
  storeIdentity(next)
  identity = next
  const stored = readIdentity()
  // A blocked write leaves the new session in memory only. Never pin some
  // other tab's concurrent login as this document's storage snapshot.
  persisted = JSON.stringify(stored ? next : null)
  assertCurrent()
}

function socketUrl(path: string, params: Record<string, string> = {}) {
  assertCurrent()
  if (!identity) throw new Error('请重新登录')
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${protocol}//${window.location.host}${path}${queryString({ api_key: identity.token, ...params })}`
}

export function logSocketUrl(name: string) {
  return socketUrl(`/System/Logs/${encodePathSegment(name)}/Stream`)
}

function getAuthHeader(token?: string): string {
  const deviceId = getOrCreateDeviceId()
  const base = `MediaBrowser Client="Linlang Admin", Device="Browser", DeviceId="${deviceId}", Version="1.0"`
  return token ? `${base}, Token="${token}"` : base
}

export { ApiError }

async function authenticatedFetch(path: string, init: RequestInit = {}) {
  assertCurrent()
  const generation = authGeneration
  const headers = new Headers(init.headers)
  headers.set('X-Emby-Authorization', getAuthHeader(identity?.token))
  let res: Response
  try {
    res = await fetch(`${BASE}${path}`, { ...init, headers })
  } catch (error) {
    assertCurrent(generation)
    if (error instanceof TypeError && !init.signal?.aborted) throw new NetworkError(error.message)
    throw error
  }
  assertCurrent(generation)
  if (!res.ok) {
    const error = await responseError(res)
    assertCurrent(generation)
    if (identity && path !== '/Users/AuthenticateByName') {
      if (invalidSession(path, error)) {
        changeIdentity(null)
        if (window.location.pathname !== '/web/login') window.location.assign('/web/login')
      } else if (res.status === 403) {
        clearViewCache()
        summary = null
        if (typeof window !== 'undefined') window.dispatchEvent(new CustomEvent('linlang:forbidden', {
          detail: { message: error.message, profile: path === `/Users/${encodePathSegment(identity.userId)}` },
        }))
      }
    }
    throw error
  }
  return { res, generation }
}

async function readBody<T>(body: Promise<T>, generation = authGeneration): Promise<T> {
  const result = await body
  assertCurrent(generation)
  return result
}

async function request<T>(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (body !== undefined) headers['Content-Type'] = 'application/json'
  const { res, generation } = await authenticatedFetch(path, {
    method,
    signal,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  assertCurrent(generation)
  if (res.status === 204) return undefined as T
  const text = await readBody(res.text(), generation)
  if (!text) return undefined as T
  try {
    return JSON.parse(text) as T
  } catch {
    throw new Error(`服务器为 ${path} 返回了无效的 JSON`)
  }
}

function noBody<T>(method: 'GET' | 'POST' | 'DELETE', path: string) {
  return async () => request<T>(method, path)
}

function postBody<B, T>(path: string) {
  return async (body: B) => request<T>('POST', path, body)
}

function queryString(params: Record<string, string | number | boolean | undefined | null>): string {
  const qs = new URLSearchParams()
  Object.entries(params).forEach(([key, value]) => {
    if (value === undefined || value === null || value === '') return
    qs.set(key, String(value))
  })
  const text = qs.toString()
  return text ? `?${text}` : ''
}

function currentUserId(): string {
  return checkIdentity() ? identity?.userId ?? '' : ''
}

async function requestBytes(method: string, path: string, body: BodyInit, contentType: string): Promise<void> {
  await authenticatedFetch(path, { method, headers: { 'Content-Type': contentType }, body })
}

export const api = {
  // 认证
  async login(username: string, password: string) {
    const generation = authGeneration
    const result = await request<{ AccessToken: string; User: User; ServerId: string }>(
      'POST', '/Users/AuthenticateByName', { Username: username, Pw: password }
    )
    assertCurrent(generation)
    if (typeof result.AccessToken !== 'string' || !result.AccessToken || !result.User?.Id
      || typeof result.ServerId !== 'string') throw new Error('登录响应缺少身份信息')
    encodePathSegment(result.User.Id)
    changeIdentity({
      token: result.AccessToken, userId: result.User.Id, serverId: result.ServerId,
      epoch: `${Date.now()}-${Math.random()}`,
    })
    summary = userSummary(result.User)
    return result
  },

  async logout() {
    const generation = authGeneration
    try {
      await request('POST', '/Sessions/Logout')
    } catch (error) {
      if (generation === authGeneration) throw error
    } finally {
      if (checkIdentity() && generation === authGeneration) changeIdentity(null)
    }
  },

  isLoggedIn() {
    return checkIdentity() && !!identity
  },

  getCurrentUserId: currentUserId,

  getCachedUserSummary(): CachedUserSummary | null {
    return summary?.id === currentUserId() ? summary : null
  },

  getInitialSetupStatus: noBody<InitialSetupStatus>('GET', '/Setup/Status'),

  async createInitialAdministrator(username: string, password: string): Promise<void> {
    return request('POST', '/Setup/InitialAdmin', { Username: username, Password: password })
  },

  // 系统
  getSystemInfo: noBody<SystemInfo>('GET', '/System/Info'),
  getSystemHealth: noBody<SystemHealthReport>('GET', '/Linlang/System/Health'),

  // 用户
  async getUsers(startIndex = 0, limit = 50): Promise<{ Items: User[]; TotalRecordCount: number }> {
    return request('GET', `/Users/Query${queryString({ StartIndex: startIndex, Limit: limit })}`)
  },

  async getUser(id: string): Promise<User> {
    const generation = authGeneration
    const user = await request<User>('GET', `/Users/${encodePathSegment(id)}`)
    assertCurrent(generation)
    if (id === currentUserId()) {
      if (user.Id !== id) throw new Error('账户信息与当前身份不匹配')
      summary = userSummary(user)
    }
    return user
  },

  async createUser(name: string, password: string, copy?: UserPermissionCopy): Promise<User> {
    if (copy && (!copy.userId || !copy.options.length)) throw new Error('请选择来源用户和至少一组权限')
    return request<User>('POST', '/Linlang/Users', {
      Name: name, Password: password, CopyFromUserId: copy?.userId, UserCopyOptions: copy?.options,
    })
  },

  async deleteUser(id: string) {
    return request('DELETE', `/Users/${encodePathSegment(id)}`)
  },

  async updateUserPolicy(id: string, policy: Partial<UserPolicy>) {
    return request('POST', `/Users/${encodePathSegment(id)}/Policy`, policy)
  },

  async updateUserConfiguration(id: string, configuration: Partial<UserConfiguration>) {
    return request('POST', `/Users/${encodePathSegment(id)}/Configuration/Partial`, configuration)
  },

  async clearUserTrackSelections(userId: string, trackType: 'audio' | 'subtitle' | 'all' = 'all'): Promise<void> {
    return request('DELETE', `/Users/${encodePathSegment(userId)}/TrackSelections/${encodePathSegment(trackType)}`)
  },

  async getUserLibraryDisplayPreferences(id = currentUserId()): Promise<LibraryDisplayPreferences> {
    return request('GET', `/Users/${encodePathSegment(id)}/Views/DisplayPreferences`)
  },

  async updateUserLibraryDisplayPreferences(id: string, orderedViews: string[], displayOrder: string[]) {
    return request('POST', `/Users/${encodePathSegment(id)}/Views/DisplayPreferences`, {
      OrderedViews: orderedViews,
      DisplayOrder: displayOrder,
    })
  },

  getParentalRatings: noBody<ParentalRatingOption[]>('GET', '/Localization/ParentalRatings'),

  async updateUser(id: string, data: Partial<User>) {
    return request('POST', `/Users/${encodePathSegment(id)}`, data)
  },

  async changePassword(id: string, currentPw: string, newPw: string) {
    return request('POST', `/Users/${encodePathSegment(id)}/Password`, { CurrentPw: currentPw, NewPw: newPw })
  },

  // 媒体库
  getLibraries: noBody<{ Items: Library[] }>('GET', '/Library/VirtualFolders/Query'),

  getLibraryDefaults(collection: string, signal?: AbortSignal) {
    return request<{ DefaultLibraryOptions: LibraryOptions }>('GET',
      `/Libraries/AvailableOptions${queryString({ LibraryContentType: collection })}`, undefined, signal)
  },

  async createLibrary(name: string, collectionType: string, paths: string[], libraryOptions?: LibraryOptions) {
    return request('POST', '/Library/VirtualFolders', {
      Name: name, CollectionType: collectionType, Paths: paths,
      RefreshLibrary: true,
      LibraryOptions: libraryOptions || {},
    })
  },

  async deleteLibrary(id: string) {
    return request('DELETE', `/Library/VirtualFolders${queryString({ Id: id })}`)
  },

  async renameLibrary(id: string, newName: string) {
    return request('POST', '/Library/VirtualFolders/Name', { Id: id, NewName: newName })
  },

  async updateLibraryOptions(id: string, options: Record<string, unknown>, expected: Partial<LibraryOptions>) {
    const { PathInfos, ...snapshot } = expected
    return request('POST', '/Library/VirtualFolders/LibraryOptions', {
      Id: id, LibraryOptions: options, ExpectedLibraryOptions: snapshot,
    })
  },

  async addLibraryPath(id: string, pathInfo: MediaPathInfo, refreshLibrary = true): Promise<void> {
    return request('POST', '/Library/VirtualFolders/Paths', {
      Id: id,
      Path: pathInfo.Path,
      PathInfo: pathInfo,
      RefreshLibrary: refreshLibrary,
    })
  },

  async updateLibraryPath(id: string, pathInfo: MediaPathInfo): Promise<void> {
    return request('POST', '/Library/VirtualFolders/Paths/Update', { Id: id, PathInfo: pathInfo })
  },

  async removeLibraryPath(id: string, path: string, refreshLibrary = true): Promise<void> {
    return request('POST', '/Library/VirtualFolders/Paths/Delete', {
      Id: id,
      Path: path,
      RefreshLibrary: refreshLibrary,
    })
  },

  async refreshLibrary(directory?: string, libraryId?: string) {
    const params = new URLSearchParams()
    if (directory) params.set('Directory', directory)
    if (libraryId) params.set('LibraryId', libraryId)
    const query = params.size > 0 ? `?${params.toString()}` : ''
    return request('POST', `/Library/Refresh${query}`)
  },

  // 虚拟媒体库
  getVirtualLibraries: noBody<VirtualLibraryListResponse>('GET', '/Linlang/VirtualLibraries'),

  getVirtualLibraryTemplates: noBody<VirtualLibraryTemplatesResponse>('GET', '/Linlang/VirtualLibraries/Templates'),

  createVirtualLibrary: postBody<UpsertVirtualLibraryRequest, VirtualLibrary>('/Linlang/VirtualLibraries'),

  async updateVirtualLibrary(id: string, payload: UpsertVirtualLibraryRequest): Promise<VirtualLibrary> {
    return request('PUT', `/Linlang/VirtualLibraries/${encodePathSegment(id)}`, payload)
  },

  async deleteVirtualLibrary(id: string): Promise<void> {
    return request('DELETE', `/Linlang/VirtualLibraries/${encodePathSegment(id)}`)
  },

  async syncSmartCollection(id: string): Promise<SmartCollectionSyncResponse> {
    return request('POST', `/Linlang/VirtualLibraries/${encodePathSegment(id)}/Sync`)
  },

  previewVirtualLibrary: postBody<VirtualLibraryPreviewRequest, VirtualLibraryPreviewResponse>('/Linlang/VirtualLibraries/Preview'),

  // 外部榜单
  getExternalLists: noBody<ExternalListListResponse>('GET', '/Linlang/ExternalLists'),

  getExternalListPresets: noBody<ExternalListPresetsResponse>('GET', '/Linlang/ExternalLists/Presets'),

  createExternalList: postBody<CreateExternalListRequest, ExternalList>('/Linlang/ExternalLists'),

  async updateExternalList(id: string, payload: UpdateExternalListRequest): Promise<ExternalList> {
    return request('PUT', `/Linlang/ExternalLists/${encodePathSegment(id)}`, payload)
  },

  async deleteExternalList(id: string, deleteTarget?: boolean): Promise<void> {
    return request(
      'DELETE',
      `/Linlang/ExternalLists/${encodePathSegment(id)}${queryString({ DeleteTarget: deleteTarget })}`,
    )
  },

  async syncExternalList(id: string): Promise<ExternalListSyncResponse> {
    return request('POST', `/Linlang/ExternalLists/${encodePathSegment(id)}/Sync`)
  },

  // 媒体库与合集封面生成器
  coverGenerator: {
    getConfig: noBody<CoverGeneratorConfigResponse>('GET', '/Linlang/CoverGenerator/Config'),

    saveConfig: postBody<UpdateCoverGeneratorConfigRequest, CoverGeneratorConfigResponse>('/Linlang/CoverGenerator/Config'),

    async previewCover(payload: CoverPreviewRequest, signal?: AbortSignal): Promise<Blob> {
      const { res, generation } = await authenticatedFetch('/Linlang/CoverGenerator/Preview', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        signal,
      })
      return readBody(res.blob(), generation)
    },

    generateCover: postBody<CoverGenerateRequest, CoverGenerateResponse>('/Linlang/CoverGenerator/Generate'),

    generateBatch: postBody<CoverBatchGenerateRequest, CoverBatchGenerateResponse>('/Linlang/CoverGenerator/GenerateBatch'),

    async uploadFont(file: File): Promise<CoverFontInfoDto> {
      const form = new FormData()
      form.append('file', file, file.name)
      const { res, generation } = await authenticatedFetch('/Linlang/CoverGenerator/Fonts', {
        method: 'POST',
        body: form,
      })
      const data = (await readBody(res.json(), generation)) as CoverFontUploadResponse
      return data.Font
    },

    async deleteFont(fontId: string): Promise<void> {
      await request<void>('DELETE', `/Linlang/CoverGenerator/Fonts/${encodePathSegment(fontId)}`)
    },
  },

  async getItemImages(id: string, signal?: AbortSignal): Promise<ImageEntry[]> {
    return request('GET', `/Items/${encodePathSegment(id)}/Images`, undefined, signal)
  },

  async uploadItemImage(id: string, imageType: string, file: File | Blob) {
    return requestBytes('POST', `/Items/${encodePathSegment(id)}/Images/${encodePathSegment(imageType)}`, file, file.type || 'application/octet-stream')
  },

  async deleteItemImage(id: string, imageType: string, index?: number): Promise<void> {
    const suffix = index === undefined ? '' : `/${encodePathSegment(index)}`
    return request('DELETE', `/Items/${encodePathSegment(id)}/Images/${encodePathSegment(imageType)}${suffix}`)
  },

  getMetadataIssues(params: MetadataIssueQuery, signal?: AbortSignal) {
    return request<MetadataIssuePage>('GET', `/Linlang/Metadata/Issues${queryString(params)}`, undefined, signal)
  },

  retryFailedMetadata: postBody<MetadataRetryRequest, MetadataRetryResult>('/Linlang/Metadata/RetryFailed'),

  async updateItemMetadata(id: string, item: ItemMetadataUpdate): Promise<void> {
    return request('POST', `/Items/${encodePathSegment(id)}`, item)
  },

  async probeItemMediaInfo(id: string): Promise<void> {
    return request('POST', `/Items/${encodePathSegment(id)}/Refresh${queryString({ ProbeOnly: true })}`)
  },

  // 刮削
  async refreshItemMetadata(id: string, replaceAll = false, recursive = false): Promise<void> {
    const mode = replaceAll ? 'FullRefresh' : 'Default'
    return request('POST', `/Items/${encodePathSegment(id)}/Refresh${queryString({
      Recursive: recursive,
      MetadataRefreshMode: mode,
      ImageRefreshMode: mode,
      ReplaceAllMetadata: replaceAll,
      ReplaceAllImages: replaceAll,
    })}`)
  },

  async searchRemote(
    itemType: 'Movie' | 'Series',
    name: string,
    year?: number,
    itemId?: string,
    searchProviderName?: string,
    signal?: AbortSignal,
  ) {
    const endpoint = itemType === 'Series' ? '/Items/RemoteSearch/Series' : '/Items/RemoteSearch/Movie'
    return request<RemoteSearchResult[]>('POST', endpoint, {
      SearchInfo: { Name: name, Year: year, ItemId: itemId },
      SearchProviderName: searchProviderName || undefined,
      IncludeDisabledProviders: Boolean(searchProviderName),
    }, signal)
  },

  async getIdentificationPreview(id: string) {
    return request<IdentificationPreview>('GET', `/Items/${encodePathSegment(id)}/MetadataEditor${queryString({ Fields: 'Identification' })}`)
  },

  async applySearchResult(
    id: string,
    providerIds: Record<string, string>,
    searchResultType?: 'Series',
  ): Promise<void> {
    return request('POST', `/Items/RemoteSearch/Apply/${encodePathSegment(id)}`, {
      ProviderIds: providerIds,
      SearchResultType: searchResultType,
    })
  },

  async getRemoteImages(id: string, imageType?: string, signal?: AbortSignal) {
    const params = queryString({ Type: imageType })
    return request<{ Images: RemoteImage[]; TotalRecordCount: number }>('GET', `/Items/${encodePathSegment(id)}/RemoteImages${params}`, undefined, signal)
  },

  async downloadRemoteImage(id: string, url: string, imageType: string, providerName?: string): Promise<void> {
    return request('POST', `/Items/${encodePathSegment(id)}/RemoteImages/Download${queryString({
      Wait: true,
      Type: imageType,
      ProviderName: providerName,
      ImageUrl: url,
    })}`)
  },

  async searchRemoteSubtitles(id: string, language: string, signal?: AbortSignal): Promise<RemoteSubtitle[]> {
    return request('GET', `/Items/${encodePathSegment(id)}/RemoteSearch/Subtitles/${encodePathSegment(language)}`, undefined, signal)
  },

  async downloadRemoteSubtitle(id: string, subtitleId: string): Promise<void> {
    return request('POST', `/Items/${encodePathSegment(id)}/RemoteSearch/Subtitles/${encodePathSegment(subtitleId)}`)
  },

  async uploadSubtitle(id: string, file: File, language = 'und'): Promise<void> {
    const bytes = new Uint8Array(await readBody(file.arrayBuffer()))
    const payload = buildSubtitleUploadPayload(file.name, bytes, language)
    return request('POST', `/Items/${encodePathSegment(id)}/Subtitles`, payload)
  },

  async deleteSubtitle(id: string, index: number): Promise<void> {
    return request('DELETE', `/Items/${encodePathSegment(id)}/Subtitles/${encodePathSegment(index)}`)
  },

  async setFavorite(id: string, favorite: boolean, userId = currentUserId()) {
    return request(favorite ? 'POST' : 'DELETE', `/Users/${encodePathSegment(userId)}/FavoriteItems/${encodePathSegment(id)}`)
  },

  async setPlayed(id: string, played: boolean, userId = currentUserId()) {
    return request(played ? 'POST' : 'DELETE', `/Users/${encodePathSegment(userId)}/PlayedItems/${encodePathSegment(id)}`)
  },

  async addPlaylistItems(playlistId: string, itemIds: string[], userId = currentUserId()) {
    return request('POST', `/Playlists/${encodePathSegment(playlistId)}/Items${queryString({ Ids: itemIds.join(','), UserId: userId })}`)
  },

  async getPlaylists(startIndex = 0, limit = 50): Promise<QueryResult<Playlist>> {
    const result = await api.getItems({
      IncludeItemTypes: 'Playlist', Recursive: true, SortBy: 'SortName', StartIndex: startIndex, Limit: limit,
    })
    return result as QueryResult<Playlist>
  },

  async getPlaylistItems(id: string, startIndex = 0, limit = 50): Promise<QueryResult<BaseItem>> {
    return request('GET', `/Playlists/${encodePathSegment(id)}/Items${queryString({ StartIndex: startIndex, Limit: limit })}`)
  },

  async createPlaylist(name: string, mediaType = 'Video') {
    return request<{ Id?: string }>('POST', `/Playlists${queryString({
      Name: name,
      MediaType: mediaType,
      UserId: currentUserId(),
    })}`)
  },

  async deletePlaylist(id: string) {
    return request('POST', `/Items/${encodePathSegment(id)}/Delete`)
  },

  async removePlaylistItems(id: string, entryIds: string[]) {
    return request('DELETE', `/Playlists/${encodePathSegment(id)}/Items${queryString({ EntryIds: entryIds.join(',') })}`)
  },

  async createCollection(name: string, itemIds: string[], isLocked = false) {
    return request('POST', `/Collections${queryString({ Name: name, Ids: itemIds.join(','), IsLocked: isLocked })}`)
  },

  async getCollections(startIndex = 0, limit = 50): Promise<QueryResult<BaseItem>> {
    return api.getItems({
      UserId: currentUserId(),
      IncludeItemTypes: 'BoxSet',
      Recursive: true,
      Fields: 'ProviderIds,Overview,ChildCount,CanDelete,LinlangIsPrivateCollection',
      SortBy: 'SortName',
      StartIndex: startIndex,
      Limit: limit,
    })
  },

  async getCollectionItems(id: string, startIndex = 0, limit = 50): Promise<QueryResult<BaseItem>> {
    return api.getItems({
      UserId: currentUserId(), ParentId: id, Recursive: false, SortBy: 'SortName',
      StartIndex: startIndex, Limit: limit, Fields: 'RunTimeTicks,ImageTags',
    })
  },

  async addCollectionItems(id: string, itemIds: string[]) {
    return request('POST', `/Collections/${encodePathSegment(id)}/Items${queryString({ Ids: itemIds.join(',') })}`)
  },

  async removeCollectionItems(id: string, itemIds: string[]) {
    return request('DELETE', `/Collections/${encodePathSegment(id)}/Items${queryString({ Ids: itemIds.join(',') })}`)
  },

  async deleteCollection(id: string) {
    return request('DELETE', `/Items/${encodePathSegment(id)}`)
  },

  // 会话
  getSessions: noBody<Session[]>('GET', '/Sessions'),

  async sendSessionCommand(id: string, name: string, commandArguments: Record<string, unknown> = {}) {
    return request('POST', `/Sessions/${encodePathSegment(id)}/Command`, { Name: name, Arguments: commandArguments })
  },

  async sendSessionPlayState(id: string, command: 'Pause' | 'Unpause' | 'Stop' | 'Seek', body: Record<string, unknown> = {}) {
    return request('POST', `/Sessions/${encodePathSegment(id)}/Playing/${encodePathSegment(command)}`, body)
  },

  async sendSessionMessage(id: string, header: string, text: string, timeoutMs = 5000) {
    return request('POST', `/Sessions/${encodePathSegment(id)}/Message${queryString({
      Header: header,
      Text: text,
      TimeoutMs: timeoutMs,
    })}`)
  },

  // 计划任务
  getScheduledTasks: noBody<ScheduledTask[]>('GET', '/ScheduledTasks'),

  async getScheduledTask(id: string) {
    return request<ScheduledTask>('GET', `/ScheduledTasks/${encodePathSegment(id)}`)
  },

  async runTask(id: string) {
    return request('POST', `/ScheduledTasks/Running/${encodePathSegment(id)}`)
  },

  async stopTask(id: string) {
    return request('DELETE', `/ScheduledTasks/Running/${encodePathSegment(id)}`)
  },

  async updateTaskTriggers(id: string, triggers: NonNullable<ScheduledTask['Triggers']>) {
    return request('POST', `/ScheduledTasks/${encodePathSegment(id)}/Triggers`, triggers)
  },

  // 日志
  async getLogs(signal?: AbortSignal): Promise<QueryResult<LogFile> & { serverTime?: number }> {
    const { res, generation } = await authenticatedFetch('/System/Logs/Query', { method: 'GET', signal })
    const serverTime = Date.parse(res.headers.get('Date') ?? '')
    const files = await readBody(res.json() as Promise<QueryResult<LogFile>>, generation)
    return { ...files, serverTime: Number.isFinite(serverTime) ? serverTime : undefined }
  },

  async getLogLines(
    name: string,
    start: number,
    limit: number,
    signal?: AbortSignal,
    tail = false,
  ): Promise<QueryResult<string>> {
    return request('GET', `/System/Logs/${encodePathSegment(name)}/Lines${queryString({
      StartIndex: tail ? undefined : start,
      Limit: limit,
      Tail: tail ? true : undefined,
    })}`, undefined, signal)
  },

  // API Keys
  async getApiKeys(startIndex: number, limit: number): Promise<QueryResult<ApiKey>> {
    return request('GET', `/Auth/Keys${queryString({ StartIndex: startIndex, Limit: limit })}`)
  },

  async createApiKey(appName: string): Promise<void> {
    return request('POST', `/Auth/Keys${queryString({ app: appName })}`)
  },

  async deleteApiKey(key: string) {
    return request('DELETE', `/Auth/Keys/${encodePathSegment(key)}`)
  },

  // 设备
  async getDevices(params: { startIndex?: number; limit?: number; sortOrder?: string } = {}): Promise<QueryResult<Device>> {
    return request('GET', `/Devices${queryString({
      StartIndex: params.startIndex,
      Limit: params.limit,
      SortOrder: params.sortOrder,
    })}`)
  },

  async deleteDevice(id: string) {
    return request('DELETE', `/Devices${queryString({ Id: id })}`)
  },

  async getDeviceOptions(id: string): Promise<{ CustomName?: string }> {
    return request('GET', `/Devices/Options${queryString({ Id: id })}`)
  },

  async updateDeviceOptions(id: string, options: { CustomName?: string }) {
    return request('POST', `/Devices/Options${queryString({ Id: id })}`, options)
  },

  async getDeviceInfo(id: string): Promise<Device> {
    return request('GET', `/Devices/Info${queryString({ Id: id })}`)
  },

  getItemCounts: noBody<ItemCounts>('GET', '/Items/Counts'),

  async getItems(params: Record<string, string | number | boolean | undefined | null>, signal?: AbortSignal): Promise<QueryResult<BaseItem>> {
    return request('GET', `/Items${queryString(params)}`, undefined, signal)
  },

  async getItem(id: string, fields?: string, signal?: AbortSignal): Promise<BaseItem> {
    return request('GET', `/Users/${encodePathSegment(currentUserId())}/Items/${encodePathSegment(id)}${queryString({ Fields: fields })}`, undefined, signal)
  },

  async getUserViews(userId = currentUserId()): Promise<QueryResult<BaseItem>> {
    return request('GET', `/Users/${encodePathSegment(userId)}/Views`)
  },

  async getLatestItems(userId = currentUserId(), params: Record<string, string | number | boolean | undefined | null> = {}): Promise<BaseItem[]> {
    return request('GET', `/Users/${encodePathSegment(userId)}/Items/Latest${queryString(params)}`)
  },

  async getResumeItems(userId = currentUserId(), limit = 12, fields?: string): Promise<QueryResult<BaseItem>> {
    return request('GET', `/Users/${encodePathSegment(userId)}/Items/Resume${queryString({ Limit: limit, Fields: fields })}`)
  },

  async getNextUp(userId = currentUserId(), limit = 12, fields?: string): Promise<QueryResult<BaseItem>> {
    return request('GET', `/Shows/NextUp${queryString({ UserId: userId, Limit: limit, Fields: fields })}`)
  },

  async getVirtualEpisodes(
    kind: 'Missing' | 'Upcoming', seriesId: string, startIndex: number, limit: number,
  ): Promise<QueryResult<VirtualEpisode>> {
    if (!seriesId.trim()) throw new Error('缺少剧集 ID')
    const query = queryString({
      ParentId: seriesId, UserId: currentUserId(), StartIndex: startIndex, Limit: limit, EnableImages: false,
    })
    return request('GET', `/Shows/${encodePathSegment(kind)}${query}`)
  },

  // 文件浏览器
  async getDirectoryContents(path: string): Promise<{ Name: string; Path: string; Type: 'Directory' | 'File' }[]> {
    return request('GET', `/Environment/DirectoryContents?${new URLSearchParams({ Path: path, IncludeFiles: 'false' })}`)
  },

  async getActivityLog(limit = 100): Promise<{ Items: ActivityEntry[]; TotalRecordCount: number }> {
    return request('GET', `/System/ActivityLog/Entries${queryString({ Limit: limit })}`)
  },

  getLocalizationOptions: noBody<LocalizationOption[]>('GET', '/Localization/Options'),

  getLocalizationCountries: noBody<LocalizationCountry[]>('GET', '/Localization/Countries'),

  // 服务器配置
  getServerConfiguration: noBody<ServerConfiguration>('GET', '/System/Configuration'),

  getMetadataProviderSettings: noBody<MetadataProviderSettings>('GET', '/Linlang/MetadataProviders'),

  getEnhancements: noBody<EnhancementsPayload>('GET', '/Linlang/Enhancements'),

  updateEnhancements: postBody<EnhancementsPatch, EnhancementsPayload>('/Linlang/Enhancements'),

  rebuildSearchIndex: noBody<BackgroundTriggerResponse>('POST', '/Linlang/Enhancements/RebuildSearchIndex'),

  triggerCatchUpRefresh: noBody<BackgroundTriggerResponse>('POST', '/Linlang/Enhancements/CatchUpRefresh'),

  getCloudDriveConfig: noBody<CloudDriveConfigView>('GET', '/Linlang/CloudDrive/Config'),

  updateCloudDriveConfig: postBody<UpdateCloudDriveConfigPayload, CloudDriveConfigView>('/Linlang/CloudDrive/Config'),

  async testCloudDriveConnection(payload?: UpdateCloudDriveConfigPayload): Promise<CloudDriveTestResult> {
    return request('POST', '/Linlang/CloudDrive/Test', payload || {})
  },

  getCloudDriveInfo: noBody<CloudDriveInfo>('GET', '/CloudDrive/Info'),

  getCloudDrivePathMappings: noBody<CloudDrivePathMappings>('GET', '/CloudDrive/PathMappings'),

  getCloudDriveStatus: noBody<CloudDriveMonitorStatus>('GET', '/CloudDrive/Status'),

  getCloudDrivePrefetchStatus: noBody<CloudDrivePrefetchStatus>('GET', '/CloudDrive/PrefetchStatus'),

  posterizarr: {
    getConfig: noBody<PosterizarrConfigView>('GET', '/Linlang/Posterizarr/Config'),
    updateConfig: postBody<UpdatePosterizarrConfigPayload, PosterizarrConfigView>('/Linlang/Posterizarr/Config'),
    testConnection: postBody<PosterizarrTestRequest, PosterizarrTestResult>('/Linlang/Posterizarr/Test'),
    getLogs: noBody<PosterizarrLogEntry[]>('GET', '/Linlang/Posterizarr/Logs'),
  },

  getDirectLinkConfig: noBody<DirectLinkConfigView>('GET', '/Linlang/DirectLink/Config'),

  updateDirectLinkConfig: postBody<UpdateDirectLinkConfigPayload, DirectLinkConfigView>('/Linlang/DirectLink/Config'),

  testDirectLink: postBody<DirectLinkTestRequest, DirectLinkTestResult>('/Linlang/DirectLink/Test'),

  getDirectLinkLogs: noBody<DirectLinkLogEntry[]>('GET', '/Linlang/DirectLink/Logs'),

  clearDirectLinkCache: noBody<DirectLinkCacheClearResult>('POST', '/Linlang/DirectLink/Cache/Clear'),

  getNotificationTypes: noBody<NotificationCategoryInfo[]>('GET', '/Notifications/Types'),

  getConfiguredNotifications: noBody<UserNotificationInfo[]>('GET', '/Notifications/Services/Configured'),

  saveConfiguredNotification: postBody<UserNotificationInfo, UserNotificationInfo>('/Notifications/Services/Configured'),

  async deleteConfiguredNotification(id: string): Promise<void> {
    return request('DELETE', `/Notifications/Services/Configured${queryString({ Id: id })}`)
  },

  testWebhook: postBody<UserNotificationInfo, WebhookTestResult>('/Linlang/Webhooks/Test'),

  async getWebhookSample(enableMultipart: boolean): Promise<NotificationSampleInfo> {
    return request('GET', `/Webhooks/Sample${queryString({ EnableMultipartFormData: enableMultipart })}`)
  },

  getWebhookDeliveries: noBody<WebhookDeliveryRecord[]>('GET', '/Linlang/Webhooks/Deliveries'),

  clearWebhookDeliveries: noBody<void>('DELETE', '/Linlang/Webhooks/Deliveries'),

  async getScrobbleStatus(provider: ScrobbleProviderId): Promise<ScrobbleStatus> {
    return request('GET', `/Linlang/Scrobble/${encodePathSegment(provider)}/Status`)
  },

  async startScrobbleDeviceCode(provider: ScrobbleProviderId): Promise<ScrobbleDeviceCodeStart> {
    return request('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/DeviceCode`, {})
  },

  async pollScrobbleDeviceCode(provider: ScrobbleProviderId): Promise<ScrobbleDevicePollResult> {
    return request('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/DevicePoll`, {})
  },

  async disconnectScrobble(provider: ScrobbleProviderId): Promise<void> {
    return request('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/Disconnect`, {})
  },

  async updateScrobbleOptions(
    provider: ScrobbleProviderId,
    payload: ScrobbleOptionsPayload,
  ): Promise<void> {
    return request('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/Options`, payload)
  },

  async importScrobble(
    provider: ScrobbleProviderId,
    forceFull: ScrobbleImportQuery['ForceFull'] = false,
  ): Promise<ScrobbleImportReport> {
    return request(
      'POST',
      `/Linlang/Scrobble/${encodePathSegment(provider)}/Sync/Import${queryString({
        ForceFull: forceFull || undefined,
      } satisfies ScrobbleImportQuery)}`,
      {},
    )
  },

  async exportScrobble(provider: ScrobbleProviderId): Promise<ScrobbleExportReport> {
    return request('POST', `/Linlang/Scrobble/${encodePathSegment(provider)}/Sync/Export`, {})
  },

  async getScrobbleLogs(provider: ScrobbleProviderId): Promise<ScrobbleLogEntry[]> {
    return request('GET', `/Linlang/Scrobble/${encodePathSegment(provider)}/Logs`)
  },

  async clearScrobbleLogs(provider: ScrobbleProviderId): Promise<void> {
    return request('DELETE', `/Linlang/Scrobble/${encodePathSegment(provider)}/Logs`)
  },

  // 播放统计
  async getPlaybackStatsSummary(params: PlaybackStatsSummaryQuery = {}): Promise<PlaybackStatsSummary> {
    return request('GET', `/Linlang/PlaybackStats/Summary${queryString(params)}`)
  },

  async getPlaybackStatsHistory(params: PlaybackHistoryQuery = {}): Promise<PlaybackHistoryPage> {
    return request('GET', `/Linlang/PlaybackStats/History${queryString(params)}`)
  },

  async deletePlaybackStatsHistoryItem(id: PlaybackHistoryEntry['Id']): Promise<void> {
    return request('DELETE', `/Linlang/PlaybackStats/History/${encodePathSegment(id)}`)
  },

  getPlaybackStatsSettings: noBody<PlaybackStatsSettings>('GET', '/Linlang/PlaybackStats/Settings'),

  updatePlaybackStatsSettings: postBody<UpdatePlaybackStatsSettingsPayload, PlaybackStatsSettings>('/Linlang/PlaybackStats/Settings'),

  async cleanupPlaybackStats(mode: PlaybackStatsCleanupRequest['Mode']): Promise<PlaybackStatsCleanupResult> {
    return request('POST', '/Linlang/PlaybackStats/Cleanup', { Mode: mode } satisfies PlaybackStatsCleanupRequest)
  },

  updateServerConfiguration: postBody<Partial<ServerConfiguration> & UpdateMetadataProviderSettingsPayload, unknown>('/System/Configuration'),

  restartServer: noBody<unknown>('POST', '/System/Restart'),

  shutdownServer: noBody<unknown>('POST', '/System/Shutdown'),

  async previewEmbyMigration(serverUrl: string, apiKey: string): Promise<EmbyMigrationPreview> {
    return request('POST', '/Linlang/Import/Emby/Preview', {
      ServerUrl: serverUrl,
      ApiKey: apiKey,
    } satisfies EmbyMigrationPreviewRequest)
  },

  importEmbyMigration: postBody<EmbyMigrationRequest, EmbyImportAccepted>('/Linlang/Import/Emby'),

  getEmbyImportJobs: noBody<EmbyImportJob[]>('GET', '/Linlang/Import/Emby'),

  async cancelEmbyImportJob(id: EmbyImportJob['Id']): Promise<EmbyImportAccepted> {
    return request('POST', `/Linlang/Import/Emby/${encodePathSegment(id)}/Cancel`)
  },

  async deleteEmbyImportJob(id: EmbyImportJob['Id']): Promise<void> {
    return request('DELETE', `/Linlang/Import/Emby/${encodePathSegment(id)}`)
  },

  getBackups: noBody<BackupListResponse>('GET', '/Linlang/Backups'),

  startBackup: noBody<BackupStatus>('POST', '/Linlang/Backups'),

  async uploadBackup(file: File): Promise<UploadedBackup> {
    const { res, generation } = await authenticatedFetch('/Linlang/Backups/Upload', {
      method: 'POST',
      headers: { 'Content-Type': 'application/gzip' },
      body: file,
    })
    return readBody(res.json(), generation) as Promise<UploadedBackup>
  },

  async restoreBackup(name: BackupFile['Name']): Promise<BackupStatus> {
    return request('POST', `/Linlang/Backups/${encodePathSegment(name)}/Restore`)
  },

  async downloadBackup(name: BackupFile['Name']): Promise<void> {
    const path = `/Linlang/Backups/${encodePathSegment(name)}`
    const { res, generation } = await authenticatedFetch(path)
    const url = URL.createObjectURL(await readBody(res.blob(), generation))
    const link = document.createElement('a')
    link.href = url
    link.download = name
    document.body.appendChild(link)
    link.click()
    link.remove()
    window.setTimeout(() => URL.revokeObjectURL(url), 60_000)
  },
}
