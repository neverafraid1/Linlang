import type {
  ExternalListDto,
  ExternalListOutputModeDto,
  ExternalListPresetDto,
  ExternalListProviderDto,
  VirtualHdrFilterDto,
  VirtualLibraryConfigDto,
  VirtualLibraryDto,
  VirtualLibraryModeDto,
  VirtualLibraryTemplateDto,
  VirtualOutputModeDto,
  VirtualRandomPickEveryDto,
  VirtualResolutionFilterDto,
  VirtualWatchedFilterDto,
} from '../generated'
import type { LibraryOptions } from '../../types/library'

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

export interface LibraryDisplayPreferences {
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
