import type { CloudDrivePathMapping, EnhancementGlobalConfig, UpdateEnhancementsRequest } from '../generated'

// The endpoint accepts a sparse Global patch, unlike the generated response shape.
export type EnhancementsPatch = Omit<UpdateEnhancementsRequest, 'Global'> & {
  Global?: Partial<EnhancementGlobalConfig>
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
