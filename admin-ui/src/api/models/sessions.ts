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
