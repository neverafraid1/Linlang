export interface CachedUserSummary {
  id: string
  name: string
  isAdmin: boolean
}

export function userSummary(user: Pick<User, 'Id' | 'Name' | 'Policy'>): CachedUserSummary {
  return { id: user.Id, name: user.Name, isAdmin: user.Policy?.IsAdministrator === true }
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
