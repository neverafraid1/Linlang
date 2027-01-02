import type { VirtualLibraryConfigDto } from '../generated'
import type { LibraryOptions } from '../../types/library'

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
  VirtualLibraryConfig?: VirtualLibraryConfigDto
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
