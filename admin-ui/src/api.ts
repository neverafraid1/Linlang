import { usersClient } from './api/clients/users.js'
import { librariesClient } from './api/clients/libraries.js'
import { coverGeneratorClient } from './api/clients/coverGenerator.js'
import { mediaClient } from './api/clients/media.js'
import { playlistsClient } from './api/clients/playlists.js'
import { sessionsClient } from './api/clients/sessions.js'
import { systemClient } from './api/clients/system.js'
import { integrationsClient } from './api/clients/integrations.js'
import { playbackClient } from './api/clients/playback.js'
import { migrationClient } from './api/clients/migration.js'
import { archiveClient } from './api/index.js'

export { ApiError } from './lib/httpError.js'
export * from './api/models/index.js'
export { captureSession, imageUrl, logSocketUrl, onSessionReset, remoteImageUrl, watchIdentity } from './api/session.js'
export { retryAdminEvents, subscribeAdminEvents, type AdminWsEvent } from './api/adminEvents.js'

export const api = {
  archive: archiveClient,
  ...usersClient,
  ...librariesClient,
  ...coverGeneratorClient,
  ...mediaClient,
  ...playlistsClient,
  ...sessionsClient,
  ...systemClient,
  ...integrationsClient,
  ...playbackClient,
  ...migrationClient,
}

export type CoverGeneratorApiAdapter = typeof api.coverGenerator
