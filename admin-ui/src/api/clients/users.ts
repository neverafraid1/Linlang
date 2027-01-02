import type {
  UserConfiguration,
  UserPolicy,
  UserPermissionCopy,
  ParentalRatingOption,
  User,
  InitialSetupStatus,
  LibraryDisplayPreferences,
} from '../models/index.js'
import { userSummary } from '../models/users.js'
import { requestJson, requestVoid, noBody, queryString } from '../transport.js'
import {
  authGeneration,
  assertCurrent,
  changeIdentity,
  checkIdentity,
  currentUserId,
  getCurrentSummary,
  isAuthenticated,
  setCurrentSummary,
} from '../session.js'
import { encodePathSegment } from '../../lib/urls.js'

export const usersClient = {
  // 认证
  async login(username: string, password: string) {
    const generation = authGeneration
    const result = await requestJson<{ AccessToken: string; User: User; ServerId: string }>(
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
    setCurrentSummary(userSummary(result.User))
    return result
  },

  async logout() {
    const generation = authGeneration
    try {
      await requestVoid('POST', '/Sessions/Logout')
    } catch (error) {
      if (generation === authGeneration) throw error
    } finally {
      if (checkIdentity() && generation === authGeneration) changeIdentity(null)
    }
  },

  isLoggedIn: isAuthenticated,
  getCurrentUserId: currentUserId,
  getCachedUserSummary: getCurrentSummary,

  getInitialSetupStatus: noBody<InitialSetupStatus>('GET', '/Setup/Status'),

  async createInitialAdministrator(username: string, password: string): Promise<void> {
    return requestVoid('POST', '/Setup/InitialAdmin', { Username: username, Password: password })
  },

  // 用户
  async getUsers(
    startIndex = 0,
    limit = 50,
    signal?: AbortSignal,
  ): Promise<{ Items: User[]; TotalRecordCount: number }> {
    return requestJson('GET', `/Users/Query${queryString({ StartIndex: startIndex, Limit: limit })}`, undefined, signal)
  },

  async getUser(id: string): Promise<User> {
    const generation = authGeneration
    const user = await requestJson<User>('GET', `/Users/${encodePathSegment(id)}`)
    assertCurrent(generation)
    if (id === currentUserId()) {
      if (user.Id !== id) throw new Error('账户信息与当前身份不匹配')
      setCurrentSummary(userSummary(user))
    }
    return user
  },

  async createUser(name: string, password: string, copy?: UserPermissionCopy): Promise<User> {
    if (copy && (!copy.userId || !copy.options.length)) throw new Error('请选择来源用户和至少一组权限')
    return requestJson<User>('POST', '/Linlang/Users', {
      Name: name, Password: password, CopyFromUserId: copy?.userId, UserCopyOptions: copy?.options,
    })
  },

  async deleteUser(id: string) {
    return requestVoid('DELETE', `/Users/${encodePathSegment(id)}`)
  },

  async updateUserPolicy(id: string, policy: Partial<UserPolicy>) {
    return requestVoid('POST', `/Users/${encodePathSegment(id)}/Policy`, policy)
  },

  async updateUserConfiguration(id: string, configuration: Partial<UserConfiguration>) {
    return requestVoid('POST', `/Users/${encodePathSegment(id)}/Configuration/Partial`, configuration)
  },

  async clearUserTrackSelections(userId: string, trackType: 'audio' | 'subtitle' | 'all' = 'all'): Promise<void> {
    return requestVoid('DELETE', `/Users/${encodePathSegment(userId)}/TrackSelections/${encodePathSegment(trackType)}`)
  },

  async getUserLibraryDisplayPreferences(id = currentUserId()): Promise<LibraryDisplayPreferences> {
    return requestJson('GET', `/Users/${encodePathSegment(id)}/Views/DisplayPreferences`)
  },

  async updateUserLibraryDisplayPreferences(id: string, orderedViews: string[], displayOrder: string[]) {
    return requestVoid('POST', `/Users/${encodePathSegment(id)}/Views/DisplayPreferences`, {
      OrderedViews: orderedViews,
      DisplayOrder: displayOrder,
    })
  },

  getParentalRatings: noBody<ParentalRatingOption[]>('GET', '/Localization/ParentalRatings'),

  async updateUser(id: string, data: Partial<User>) {
    return requestVoid('POST', `/Users/${encodePathSegment(id)}`, data)
  },

  async changePassword(id: string, currentPw: string, newPw: string) {
    return requestVoid('POST', `/Users/${encodePathSegment(id)}/Password`, { CurrentPw: currentPw, NewPw: newPw })
  },
}
