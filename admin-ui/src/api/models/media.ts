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

export interface QueryResult<T> {
  Items: T[]
  TotalRecordCount: number
}

export interface Playlist {
  Id: string
  Name: string
  UserId?: string
  MediaType?: string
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
