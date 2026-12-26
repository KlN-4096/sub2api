/**
 * Admin API Keys API endpoints
 * Handles API key management for administrators
 */

import { apiClient } from '../client'
import type { ApiKey } from '@/types'

export interface UpdateApiKeyGroupResult {
  api_key: ApiKey
  auto_granted_group_access: boolean
  granted_group_id?: number
  granted_group_name?: string
}

/**
 * Update an API key's group binding
 * @param id - API Key ID
 * @param groupId - Group ID (0 to unbind, positive to bind, null/undefined to skip)
 * @returns Updated API key with auto-grant info
 */
export async function updateApiKeyGroup(id: number, groupId: number | null): Promise<UpdateApiKeyGroupResult> {
  const { data } = await apiClient.put<UpdateApiKeyGroupResult>(`/admin/api-keys/${id}`, {
    group_id: groupId === null ? 0 : groupId
  })
  return data
}

export interface CodexToolSettings {
  accounts: { id: number; name: string }[]
  available: string[]
  account_id: number
  tools: string[]
  stale: boolean
  recent: {
    user_id: number
    account_id: number
    tool: string
    status: string
    created_at: string
  }[]
}

export const apiKeysAPI = {
  updateApiKeyGroup,
  async getCodexTools(id: number): Promise<CodexToolSettings> {
    const { data } = await apiClient.get<CodexToolSettings>(`/admin/api-keys/${id}/codex-tools`)
    return data
  },
  async setCodexTools(id: number, accountID: number, tools: string[]): Promise<void> {
    await apiClient.put(`/admin/api-keys/${id}/codex-tools`, { account_id: accountID, tools })
  }
}

export default apiKeysAPI
