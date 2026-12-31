import type { MetadataProviderSettings } from '../generated'
import type { PlaybackTrackPreferences } from './users'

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

export interface InitialSetupStatus {
  NeedsInitialAdmin: boolean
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
