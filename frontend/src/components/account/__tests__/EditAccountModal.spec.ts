import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { defineComponent } from 'vue'
import CPRConnectionForm from '../CPRConnectionForm.vue'
import { flushPromises, mount } from '@vue/test-utils'
import {
  BUILTIN_PLATFORM_CATALOG,
  resetPlatformCatalog,
  setPlatformCatalog
} from '@/constants/platformCatalog'

const { updateAccountMock, checkMixedChannelRiskMock, previewUpstreamGroup, authIsSimpleMode, showErrorMock } = vi.hoisted(() => ({
  updateAccountMock: vi.fn(),
  previewUpstreamGroup: vi.fn(),
  checkMixedChannelRiskMock: vi.fn(),
  authIsSimpleMode: { value: true },
  showErrorMock: vi.fn()
}))

vi.mock('@/stores/app', () => ({
  useAppStore: () => ({
    showError: showErrorMock,
    showSuccess: vi.fn(),
    showInfo: vi.fn()
  })
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: () => ({
    get isSimpleMode() {
      return authIsSimpleMode.value
    }
  })
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    accounts: {
      update: updateAccountMock,
      previewUpstreamGroup,
      checkMixedChannelRisk: checkMixedChannelRiskMock
    },
    settings: {
      getWebSearchEmulationConfig: vi.fn().mockResolvedValue({ enabled: false, providers: [] }),
      getSettings: vi.fn().mockResolvedValue({})
    },
    tlsFingerprintProfiles: {
      list: vi.fn().mockResolvedValue([])
    }
  }
}))

// Codex 客户端身份卡片自带请求：本 spec 不涉及，挂起以免 jsdom 真的发 XHR。
vi.mock('@/api/admin/codexClientProfile', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/admin/codexClientProfile')>()),
  getCodexClientProfile: vi.fn(() => new Promise(() => {})),
  previewCodexClientProfile: vi.fn(() => new Promise(() => {})),
}))
vi.mock('@/api/admin/accounts', () => ({
  getAntigravityDefaultModelMapping: vi.fn()
}))

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({
      t: (key: string) => key
    })
  }
})

import EditAccountModal from '../EditAccountModal.vue'
import { getCodexClientProfile } from '@/api/admin/codexClientProfile'

const BaseDialogStub = defineComponent({
  name: 'BaseDialog',
  props: {
    show: {
      type: Boolean,
      default: false
    }
  },
  template: '<div v-if="show"><slot /><slot name="footer" /></div>'
})

const ModelWhitelistSelectorStub = defineComponent({
  name: 'ModelWhitelistSelector',
  props: {
    modelMappings: { type: Array, default: () => [] },
    modelValue: {
      type: Array,
      default: () => []
    }
  },
  emits: ['update:modelValue'],
  template: `
    <div>
      <button
        type="button"
        data-testid="rewrite-to-snapshot"
        @click="$emit('update:modelValue', ['gpt-5.2-2025-12-11'])"
      >
        rewrite
      </button>
      <span data-testid="model-whitelist-value">
        {{ Array.isArray(modelValue) ? modelValue.join(',') : '' }}
      </span>
    </div>
  `
})

const SelectStub = defineComponent({
  name: 'SelectStub',
  props: {
    modelValue: {
      type: [String, Number, Boolean, null],
      default: ''
    },
    options: {
      type: Array,
      default: () => []
    }
  },
  emits: ['update:modelValue'],
  template: `
    <select
      v-bind="$attrs"
      :value="modelValue"
      @change="$emit('update:modelValue', $event.target.value)"
    >
      <option v-for="option in options" :key="option.value" :value="option.value">
        {{ option.label }}
      </option>
    </select>
  `
})

const GroupSelectorStub = defineComponent({
  name: 'GroupSelector',
  props: {
    modelValue: {
      type: Array,
      default: () => []
    }
  },
  emits: ['update:modelValue'],
  template: `
    <div data-testid="group-selector">
      <button
        type="button"
        data-testid="set-shadow-group"
        @click="$emit('update:modelValue', [7])"
      >
        group
      </button>
    </div>
  `
})

function buildAccount() {
  return {
    id: 1,
    name: 'OpenAI Key',
    notes: '',
    platform: 'openai',
    type: 'apikey',
    credentials: {
      api_key: 'sk-test',
      base_url: 'https://api.openai.com',
      model_mapping: {
        'gpt-5.2': 'gpt-5.2'
      }
    },
    extra: {},
    proxy_id: null,
    concurrency: 1,
    priority: 1,
    rate_multiplier: 1,
    status: 'active',
    group_ids: [],
    expires_at: null,
    auto_pause_on_expired: false
  } as any
}

function buildOpenAISparkShadowAccount() {
  const account = buildAccount()
  return {
    ...account,
    id: 4,
    name: 'OpenAI Spark Shadow',
    type: 'oauth',
    parent_account_id: 1,
    credentials: {
      access_token: 'parent-access-token',
      refresh_token: 'parent-refresh-token',
      api_key: 'sk-parent',
      base_url: 'https://api.openai.com',
      model_mapping: {
        'gpt-5.3-codex-spark': 'gpt-5.3-codex-spark'
      },
      compact_model_mapping: {
        'gpt-5.3-codex-spark': 'gpt-5.3-codex-spark-compact'
      }
    },
    group_ids: []
  } as any
}

function buildVertexAccount() {
  return {
    id: 2,
    name: 'Vertex SA',
    notes: '',
    platform: 'gemini',
    type: 'service_account',
    credentials: {
      service_account_json: '{"type":"service_account","client_email":"sa@example.iam.gserviceaccount.com","private_key":"-----BEGIN PRIVATE KEY-----\\nMIIE\\n-----END PRIVATE KEY-----\\n"}',
      project_id: 'demo-project',
      client_email: 'sa@example.iam.gserviceaccount.com',
      location: 'us-central1',
      tier_id: 'vertex'
    },
    extra: {},
    proxy_id: null,
    concurrency: 1,
    priority: 1,
    rate_multiplier: 1,
    status: 'active',
    group_ids: [],
    expires_at: null,
    auto_pause_on_expired: false
  } as any
}

function buildAntigravityAccount(projectId = 'configured-project') {
  return {
    id: 3,
    name: 'Antigravity OAuth',
    notes: '',
    platform: 'antigravity',
    type: 'oauth',
    credentials: {
      antigravity_project_id: projectId,
      model_mapping: {
        'gemini-2.5-flash': 'gemini-2.5-flash'
      }
    },
    extra: {},
    proxy_id: null,
    concurrency: 1,
    priority: 1,
    rate_multiplier: 1,
    status: 'active',
    group_ids: [],
    expires_at: null,
    auto_pause_on_expired: false
  } as any
}

function buildGrokOAuthAccount() {
  return {
    id: 5,
    name: 'Grok OAuth',
    notes: '',
    platform: 'grok',
    type: 'oauth',
    credentials: {
      refresh_token: 'grok-rt',
      base_url: 'https://api.x.ai/v1',
      model_mapping: {
        'grok-latest': 'grok-4.3'
      }
    },
    extra: {},
    proxy_id: null,
    concurrency: 1,
    priority: 1,
    rate_multiplier: 1,
    status: 'active',
    group_ids: [],
    expires_at: null,
    auto_pause_on_expired: false
  } as any
}

function buildGrokAPIKeyAccount() {
  return {
    ...buildAccount(),
    id: 6,
    name: 'Grok API Key',
    platform: 'grok',
    credentials: {},
    credentials_status: { has_api_key: true },
    concurrency: 2
  } as any
}

function buildOpenAISetupTokenAccount() {
  return {
    ...buildAccount(),
    type: 'setup-token',
    extra: {
      openai_oauth_responses_websockets_v2_mode: 'ctx_pool',
      openai_oauth_responses_websockets_v2_enabled: true
    }
  } as any
}

function buildOpenAIOAuthParentAccount() {
  return {
    ...buildAccount(),
    id: 7,
    name: 'OpenAI OAuth Parent',
    type: 'oauth',
    parent_account_id: null,
    credentials: { access_token: 'oauth-token' },
    extra: {}
  } as any
}

function mountModal(account = buildAccount(), renderGroupSelector = false) {
  return mount(EditAccountModal, {
    props: {
      show: true,
      account,
      proxies: [],
      groups: []
    },
    global: {
      stubs: {
        BaseDialog: BaseDialogStub,
        Select: SelectStub,
        Icon: true,
        ProxySelector: true,
        GroupSelector: renderGroupSelector ? false : GroupSelectorStub,
        ModelWhitelistSelector: ModelWhitelistSelectorStub
      }
    }
  })
}

describe('EditAccountModal', () => {
  it('saves unchanged CPR credentials without requiring a new remote connection', async () => {
    const account = { ...buildAccount(), type: 'cpr', credentials: { base_url: 'http://127.0.0.1:18081', cpr_account_id: 'acct_1' } }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.getComponent(CPRConnectionForm).props('existingAccountId')).toBe(account.id)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    await flushPromises()
    expect(updateAccountMock).toHaveBeenCalledOnce()
    expect(updateAccountMock.mock.calls[0]?.[1]?.cpr_auto_configure).toBe(false)
    wrapper.unmount()
  })

  it('keeps the redacted Vertex API key when saving without entering a new one', async () => {
    const account = buildVertexAccount()
    account.credentials = {
      auth_mode: 'apikey',
      project_id: 'demo-project',
      location: 'us-central1',
      tier_id: 'vertex'
    }
    account.credentials_status = { has_api_key: true }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-vertex-api-key-input"]').exists()).toBe(true)
    await wrapper.get('[data-testid="edit-vertex-api-key-project-id-input"]').setValue('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const credentials = updateAccountMock.mock.calls[0]?.[1]?.credentials
    expect(credentials).toMatchObject({ auth_mode: 'apikey', location: 'us-central1', tier_id: 'vertex' })
    expect(credentials).not.toHaveProperty('api_key')
    expect(credentials).not.toHaveProperty('project_id')
  })

  it('submits a rotated Vertex API key', async () => {
    const account = buildVertexAccount()
    account.credentials = { auth_mode: 'apikey', location: 'global', tier_id: 'vertex' }
    account.credentials_status = { has_api_key: true }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="edit-vertex-api-key-input"]').setValue(' rotated-key ')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.api_key).toBe('rotated-key')
  })

  it('blocks Vertex API key save when no key exists and none is entered', async () => {
    const account = buildVertexAccount()
    account.credentials = { auth_mode: 'apikey', location: 'global', tier_id: 'vertex' }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).not.toHaveBeenCalled()
  })

  it('requires an explicit quality guard action and saves wait defaults independently of the pool', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {}
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.get<HTMLInputElement>('[data-testid="edit-quality-guard-enabled"]').element.checked).toBe(false)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-section"]').exists()).toBe(false)
    await wrapper.get('[data-testid="edit-quality-guard-enabled"]').setValue(true)
    expect(wrapper.get<HTMLSelectElement>('[data-testid="edit-quality-guard-mode"]').element.value).toBe('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).not.toHaveBeenCalled()
    await wrapper.get('[data-testid="edit-quality-guard-mode"]').setValue('wait')
    expect(wrapper.get<HTMLInputElement>('[data-testid="edit-quality-guard-attempts"]').element.value).toBe('20')
    expect(wrapper.get<HTMLInputElement>('[data-testid="edit-quality-guard-interval"]').element.value).toBe('5')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toMatchObject({
      openai_quality_guard_enabled: true, openai_quality_guard_mode: 'wait',
      openai_quality_guard_max_attempts: 20, openai_quality_guard_interval_s: 5
    })
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra.openai_gwpool).not.toBe(true)
  })

  it('loads quality guard block mode, resets on account change and removes disabled settings', async () => {
    const account = buildAccount()
    account.type = 'setup-token'
    account.extra = { openai_quality_guard_enabled: true, openai_quality_guard_mode: 'block', openai_quality_guard_max_attempts: 9 }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.get<HTMLSelectElement>('[data-testid="edit-quality-guard-mode"]').element.value).toBe('block')
    expect(wrapper.find('[data-testid="edit-quality-guard-attempts"]').exists()).toBe(false)
    await wrapper.get('[data-testid="edit-quality-guard-enabled"]').setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_quality_guard_enabled')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_quality_guard_mode')
    await wrapper.setProps({ account: { ...account, id: account.id + 1, extra: {} } })
    await wrapper.get('[data-testid="edit-quality-guard-enabled"]').setValue(true)
    expect(wrapper.get<HTMLSelectElement>('[data-testid="edit-quality-guard-mode"]').element.value).toBe('')
    await wrapper.setProps({ account: { ...account, type: 'apikey' } })
    expect(wrapper.find('[data-testid="edit-quality-guard-section"]').exists()).toBe(false)
  })

  it('saves turn-state relay independently of the quality guard', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {}
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.get<HTMLInputElement>('[data-testid="edit-turn-state-relay-enabled"]').element.checked).toBe(false)
    await wrapper.get('[data-testid="edit-turn-state-relay-enabled"]').setValue(true)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    const saved = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(saved).toMatchObject({ openai_turn_state_relay_enabled: true })
    expect(saved).not.toHaveProperty('openai_quality_guard_enabled')
    expect(saved).not.toHaveProperty('openai_quality_guard_mode')
  })

  it('saves the account Codex client profile and clears it back to inherit', async () => {
    const profile = { client: 'cli', platform: 'linux', versionMode: 'latest' }
    vi.mocked(getCodexClientProfile).mockResolvedValueOnce({
      global: null,
      effective: { user_agent: 'Codex Desktop/0.163.0', originator: 'Codex Desktop', version: '0.163.0' },
      fallback: { user_agent: 'Codex Desktop/0.163.0', originator: 'Codex Desktop', version: '0.163.0' },
      presets: [
        { profile: { client: 'desktop', platform: 'macos', versionMode: 'latest' }, originator: 'Codex Desktop', os_type: 'Mac OS', os_version: '26.7.1', arch: 'arm64', terminal: 'unknown' },
        { profile, originator: 'codex_cli_rs', os_type: 'Ubuntu', os_version: '26.4.0', arch: 'x86_64', terminal: 'unknown' },
      ],
      max_version_lag: 10,
      refreshing: false,
      desktop: {} as never,
      cli: [],
    } as never)
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { codex_client_profile: profile }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    await flushPromises()
    expect(wrapper.find('[data-testid="edit-codex-client-profile"]').exists()).toBe(true)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_client_profile).toEqual(profile)

    await wrapper.get('[data-testid="codex-profile-preset"]').setValue('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[1]?.[1]?.extra).not.toHaveProperty('codex_client_profile')
  })

  it('keeps the custom UA and the preset as one choice of the identity select', async () => {
    const profile = { client: 'cli', platform: 'linux', versionMode: 'latest' }
    const customUA = 'codex_cli_rs/0.160.0 (Windows 10.0.26100; x86_64) unknown'
    vi.mocked(getCodexClientProfile).mockResolvedValueOnce({
      global: null,
      effective: { user_agent: 'Codex Desktop/0.163.0', originator: 'Codex Desktop', version: '0.163.0' },
      fallback: { user_agent: 'Codex Desktop/0.163.0', originator: 'Codex Desktop', version: '0.163.0' },
      presets: [{ profile, originator: 'codex_cli_rs', os_type: 'Ubuntu', os_version: '26.4.0', arch: 'x86_64', terminal: 'unknown' }],
      max_version_lag: 10,
      refreshing: false,
      desktop: {} as never,
      cli: [],
    } as never)
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { codex_user_agent: customUA }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    await flushPromises()
    const select = () => wrapper.get<HTMLSelectElement>('[data-testid="codex-profile-preset"]')
    const uaInput = () => wrapper.find<HTMLInputElement>('[data-testid="edit-codex-user-agent-input"]')
    const submit = async () => {
      await wrapper.get('form#edit-account-form').trigger('submit.prevent')
      return updateAccountMock.mock.calls.at(-1)?.[1]?.extra
    }

    expect(select().element.value).toBe('custom')
    expect(uaInput().element.value).toBe(customUA)
    let saved = await submit()
    expect(saved).toMatchObject({ codex_user_agent: customUA })
    expect(saved).not.toHaveProperty('codex_client_profile')

    await select().setValue('cli:linux')
    expect(uaInput().exists()).toBe(false)
    saved = await submit()
    expect(saved?.codex_client_profile).toEqual(profile)
    expect(saved).not.toHaveProperty('codex_user_agent')

    await select().setValue('')
    saved = await submit()
    expect(saved).not.toHaveProperty('codex_client_profile')
    expect(saved).not.toHaveProperty('codex_user_agent')
  })

  it('hides the Codex client profile on spark shadows', async () => {
    vi.mocked(getCodexClientProfile).mockResolvedValueOnce({ presets: [], max_version_lag: 10, effective: { user_agent: '' } } as never)
    const shadow = { ...buildOpenAIOAuthParentAccount(), id: 8, parent_account_id: 7 }
    const wrapper = mountModal(shadow)
    await flushPromises()
    expect(wrapper.find('[data-testid="edit-codex-client-profile"]').exists()).toBe(false)
    // 影子行没有预设面板，自己的自定义 UA 照旧直接可编辑。
    expect(wrapper.find('[data-testid="edit-codex-user-agent-input"]').exists()).toBe(true)
  })

  it('loads and clears turn-state relay', async () => {
    const account = buildAccount()
    account.type = 'setup-token'
    account.extra = { openai_turn_state_relay_enabled: true }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.get<HTMLInputElement>('[data-testid="edit-turn-state-relay-enabled"]').element.checked).toBe(true)
    await wrapper.get('[data-testid="edit-turn-state-relay-enabled"]').setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_turn_state_relay_enabled')
  })

  it('offers turn-state relay on CPR accounts without the quality guard', async () => {
    const account = { ...buildAccount(), type: 'cpr', extra: {}, credentials: { base_url: 'http://127.0.0.1:18081', cpr_account_id: 'acct_1' } }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-quality-guard-enabled"]').exists()).toBe(false)
    await wrapper.get('[data-testid="edit-turn-state-relay-enabled"]').setValue(true)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    await flushPromises()
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toMatchObject({ openai_turn_state_relay_enabled: true })
  })

  it('notes that gateway-pool accounts do not relay turn-state', () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true }
    const wrapper = mountModal(account)
    expect(wrapper.get('[data-testid="edit-gwpool-shutdown-note"]').text()).toBe('admin.accounts.openai.gwpoolShutdownNote')
    expect(wrapper.text()).toContain('admin.accounts.openai.turnStateRelayPool')
    const plain = mountModal({ ...account, id: account.id + 1, extra: {} })
    expect(plain.text()).not.toContain('admin.accounts.openai.turnStateRelayPool')
  })

  beforeEach(() => {
    authIsSimpleMode.value = true
  })

  afterEach(() => vi.useRealTimers())

  it('uses the saved connection until the administrator changes the upstream', async () => {
    const account = buildAccount()
    account.notes = 'local notes'
    const wrapper = mountModal(account)
    const sync = wrapper.getComponent({ name: 'UpstreamGroupSyncButton' }).get('button')
    previewUpstreamGroup.mockResolvedValue({ name: 'Updated group' })
    await sync.trigger('click')
    await flushPromises()
    expect(previewUpstreamGroup).toHaveBeenLastCalledWith({ account_id: account.id }, expect.anything())
    expect(wrapper.get<HTMLInputElement>('[data-tour="edit-account-form-name"]').element.value).toBe('Updated group')
    expect(wrapper.get<HTMLTextAreaElement>('textarea').element.value).toBe('local notes')

    await wrapper.get('input[placeholder="https://api.openai.com"]').setValue('https://new-relay.example')
    expect(sync.element.disabled).toBe(true)
    await wrapper.get('input[type="password"]').setValue('replacement-key')
    await sync.trigger('click')
    expect(previewUpstreamGroup).toHaveBeenLastCalledWith({
      platform: 'openai', base_url: 'https://new-relay.example', api_key: 'replacement-key', proxy_id: null
    }, expect.anything())
    wrapper.unmount()
  })

  it.each(['apikey', 'oauth'])('can opt a passthrough %s account into model filtering without changing groups', async (type) => {
    const account = buildAccount()
    account.type = type
    account.extra = { openai_passthrough: true }
    account.group_ids = [17]
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)

    expect(wrapper.findComponent(ModelWhitelistSelectorStub).exists()).toBe(false)
    await wrapper.get('[data-testid="edit-openai-passthrough-model-filter"]').setValue(true)
    await wrapper.get('[data-testid="rewrite-to-snapshot"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    const payload = updateAccountMock.mock.calls[0]?.[1]
    expect(payload.extra.openai_passthrough).toBe(true)
    expect(payload.extra.openai_passthrough_model_filter).toBe(true)
    expect(payload.credentials.model_mapping).toEqual({ 'gpt-5.2-2025-12-11': 'gpt-5.2-2025-12-11' })
    expect(payload.group_ids).toEqual([17])
    wrapper.unmount()
  })

  it('loads the saved model filter and removes it when passthrough is disabled', async () => {
    const account = buildAccount()
    account.extra = { openai_passthrough: true, openai_passthrough_model_filter: true }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)

    expect(wrapper.get<HTMLInputElement>('[data-testid="edit-openai-passthrough-model-filter"]').element.checked).toBe(true)
    expect(wrapper.findComponent(ModelWhitelistSelectorStub).exists()).toBe(true)
    await wrapper.get('[data-testid="edit-openai-passthrough-toggle"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_passthrough_model_filter')
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials.model_mapping).toEqual(account.credentials.model_mapping)
    wrapper.unmount()
  })

  it('passes existing non-identity mappings to the whitelist selector and preserves them on save', async () => {
    const account = buildAccount()
    account.credentials.model_mapping = { 'gpt-5.2': 'gpt-5.2', 'gpt-latest': 'deepseek-chat' }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.getComponent(ModelWhitelistSelectorStub).props('modelMappings')).toEqual([
      { from: 'gpt-latest', to: 'deepseek-chat' }
    ])
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.model_mapping).toEqual(account.credentials.model_mapping)
    await wrapper.setProps({ show: false })
    await wrapper.setProps({ show: true, account: { ...account } })
    expect(wrapper.getComponent(ModelWhitelistSelectorStub).props('modelMappings')).toEqual([
      { from: 'gpt-latest', to: 'deepseek-chat' }
    ])
  })

  it('sets expiry presets from now instead of extending the saved expiry', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date('2028-02-29T12:34:00'))
    const account = buildAccount()
    account.expires_at = new Date('2030-06-15T09:00:00').getTime() / 1000
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    const input = wrapper.get<HTMLInputElement>('input[type="datetime-local"]')

    for (const [label, expected] of [
      ['payment.oneMonth', '2028-03-29T12:34'],
      ['payment.oneYear', '2029-02-28T12:34'],
    ]) {
      const button = wrapper.findAll('button').find((candidate) => candidate.text() === label)!
      expect(button.attributes('type')).toBe('button')
      await button.trigger('click')
      expect(input.element.value).toBe(expected)
      expect(updateAccountMock).not.toHaveBeenCalled()
    }

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.expires_at).toBe(new Date('2029-02-28T12:34:00').getTime() / 1000)
    wrapper.unmount()
  })

  it('can clear a selected expiry preset before saving the account', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    const button = wrapper.findAll('button').find((candidate) => candidate.text() === 'payment.oneYear')!
    await button.trigger('click')
    const input = wrapper.get<HTMLInputElement>('input[type="datetime-local"]')
    expect(input.element.value).not.toBe('')
    await input.setValue('')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.expires_at).toBe(0)
    wrapper.unmount()
  })

  it('allows removing assigned inactive groups and undoing the selection before saving', async () => {
    authIsSimpleMode.value = false
    const account = buildAccount()
    const activeGroup = {
      id: 1,
      name: 'Active group',
      platform: 'openai',
      status: 'active',
      subscription_type: 'standard',
      rate_multiplier: 1
    }
    const inactiveGroup = { ...activeGroup, id: 2, name: 'Paused group', status: 'inactive' }
    account.group_ids = [1, 2]
    account.groups = [
      { ...activeGroup, name: 'Outdated name' },
      inactiveGroup,
      inactiveGroup,
      { ...inactiveGroup, id: 3, name: 'Unassigned paused group' }
    ]
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account, true)
    await wrapper.setProps({ groups: [activeGroup] as any })
    const selector = wrapper.get('[data-tour="account-form-groups"]')
    expect(selector.findAll('input[type="checkbox"]').map(input => input.attributes('value')))
      .toEqual(['1', '2'])
    expect(selector.text()).toContain('Active group')
    expect(selector.text()).not.toContain('Outdated name')
    const pausedCheckbox = selector.get<HTMLInputElement>('input[value="2"]')
    expect(pausedCheckbox.element.checked).toBe(true)

    await pausedCheckbox.setValue(false)
    expect(selector.get<HTMLInputElement>('input[value="2"]').element.checked).toBe(false)
    await pausedCheckbox.setValue(true)
    expect(pausedCheckbox.element.checked).toBe(true)
    await pausedCheckbox.setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.group_ids).toEqual([1])
    expect(account.group_ids).toEqual([1, 2])
  })

  it('reopening the same account rehydrates the OpenAI whitelist from props', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    expect(wrapper.get('[data-testid="model-whitelist-value"]').text()).toBe('gpt-5.2')

    await wrapper.get('[data-testid="rewrite-to-snapshot"]').trigger('click')
    expect(wrapper.get('[data-testid="model-whitelist-value"]').text()).toBe('gpt-5.2-2025-12-11')

    await wrapper.setProps({ show: false })
    await wrapper.setProps({ show: true })

    expect(wrapper.get('[data-testid="model-whitelist-value"]').text()).toBe('gpt-5.2')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.model_mapping).toEqual({
      'gpt-5.2': 'gpt-5.2'
    })
  })

  it('preserves OpenCode Zen account type and endpoints on submit', async () => {
    const account = buildAccount()
    account.platform = 'opencode_go'
    account.credentials = {
      api_key: 'sk-opencode',
      account_mode: 'zen',
      api_protocol: 'adaptive',
      base_url: 'https://opencode.ai/zen/v1',
      api_base_urls: {
        chat_completions: 'https://opencode.ai/zen/v1',
        anthropic: 'https://opencode.ai/zen',
        responses: 'https://opencode.ai/zen/v1'
      },
      protocol_rules: [
        { pattern: 'grok-*', protocol: 'responses' },
        { pattern: 'gpt-*', protocol: 'responses' },
        { pattern: 'muse-spark-*', protocol: 'responses' },
        { pattern: 'claude-*', protocol: 'anthropic' },
        { pattern: 'qwen*', protocol: 'anthropic' }
      ]
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      account_mode: 'zen',
      api_protocol: 'adaptive',
      base_url: 'https://opencode.ai/zen/v1',
      api_base_urls: {
        chat_completions: 'https://opencode.ai/zen/v1',
        anthropic: 'https://opencode.ai/zen',
        responses: 'https://opencode.ai/zen/v1'
      },
      protocol_rules: [
        { pattern: 'grok-*', protocol: 'responses' },
        { pattern: 'gpt-*', protocol: 'responses' },
        { pattern: 'muse-spark-*', protocol: 'responses' },
        { pattern: 'claude-*', protocol: 'anthropic' },
        { pattern: 'qwen*', protocol: 'anthropic' }
      ]
    })
  })

  it('edits the Ollama Cloud monthly credit in credits mode', async () => {
    const account = buildAccount()
    account.platform = 'ollama_cloud'
    account.credentials = {
      api_key: 'sk-ollama',
      account_mode: 'ollama_credits',
      api_protocol: 'chat_completions',
      base_url: 'https://ollama.com/v1',
      monthly_credit_usd: 60
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    const input = wrapper.get('[data-testid="edit-ollama-monthly-credit-usd"]')
    expect((input.element as HTMLInputElement).value).toBe('60')
    await input.setValue('300')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      account_mode: 'ollama_credits',
      monthly_credit_usd: 300
    })
  })

  it('drops the Ollama Cloud monthly credit in legacy mode', async () => {
    const account = buildAccount()
    account.platform = 'ollama_cloud'
    account.credentials = {
      api_key: 'sk-ollama',
      account_mode: 'ollama_legacy',
      api_protocol: 'chat_completions',
      base_url: 'https://ollama.com/v1',
      monthly_credit_usd: 60
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-ollama-monthly-credit-usd"]').exists()).toBe(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const credentials = updateAccountMock.mock.calls[0]?.[1]?.credentials
    expect(credentials).toMatchObject({ account_mode: 'ollama_legacy' })
    expect('monthly_credit_usd' in credentials).toBe(false)
  })

  it('treats a legacy OpenCode account without account_mode as GO', async () => {
    const account = buildAccount()
    account.platform = 'opencode_go'
    account.credentials = {
      api_key: 'sk-opencode',
      api_protocol: 'adaptive',
      base_url: 'https://opencode.ai/zen/go/v1',
      api_base_urls: {
        chat_completions: 'https://opencode.ai/zen/go/v1',
        anthropic: 'https://opencode.ai/zen/go',
        responses: 'https://opencode.ai/zen/go/v1'
      }
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      account_mode: 'go',
      api_protocol: 'adaptive',
      base_url: 'https://opencode.ai/zen/go/v1'
    })
  })

  describe('providers using the generic form', () => {
    beforeEach(() => {
      setPlatformCatalog({
        platforms: [
          ...BUILTIN_PLATFORM_CATALOG.platforms,
          {
            id: 'acme_router',
            display_name: 'Acme Router',
            gateway: 'openai',
            cn_provider: false,
            multi_protocol: {
              default_mode: 'standard',
              routing: 'by_model',
              modes: [
                {
                  mode: 'standard',
                  base_urls: {
                    chat_completions: 'https://api.acme-router.example/provider/v1',
                    anthropic: 'https://api.acme-router.example/provider'
                  },
                  protocol_rules: [{ pattern: 'claude-*', protocol: 'anthropic' }]
                },
                {
                  mode: 'team',
                  base_urls: {
                    chat_completions: 'https://team.acme-router.example/provider/v1',
                    anthropic: 'https://team.acme-router.example/provider'
                  },
                  protocol_rules: [{ pattern: 'sonnet-*', protocol: 'anthropic' }]
                }
              ]
            }
          }
        ],
        composite_precedence: [...BUILTIN_PLATFORM_CATALOG.composite_precedence, 'acme_router']
      })
      checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    })

    afterEach(() => {
      resetPlatformCatalog()
    })

    function commandCodeAccount() {
      const account = buildAccount()
      account.platform = 'acme_router'
      account.credentials = {
        api_key: 'sk-cc',
        account_mode: 'standard',
        api_protocol: 'adaptive',
        base_url: 'https://relay.example.com/v1',
        api_base_urls: {
          chat_completions: 'https://relay.example.com/v1',
          anthropic: 'https://relay.example.com'
        },
        protocol_rules: [{ pattern: 'custom-*', protocol: 'anthropic' }]
      }
      updateAccountMock.mockReset().mockResolvedValue(account)
      return account
    }

    it('preserves stored endpoints and rules on submit', async () => {
      const wrapper = mountModal(commandCodeAccount())
      await wrapper.get('form#edit-account-form').trigger('submit.prevent')

      expect(updateAccountMock).toHaveBeenCalledTimes(1)
      expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
        account_mode: 'standard',
        api_protocol: 'adaptive',
        base_url: 'https://relay.example.com/v1',
        api_base_urls: {
          chat_completions: 'https://relay.example.com/v1',
          anthropic: 'https://relay.example.com'
        },
        protocol_rules: [{ pattern: 'custom-*', protocol: 'anthropic' }]
      })
      expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.api_base_urls).not.toHaveProperty('responses')
    })

    it('offers the provider modes and keeps customised endpoints when switching mode', async () => {
      const wrapper = mountModal(commandCodeAccount())
      const modeButtons = wrapper.get('[data-testid="edit-generic-account-mode"]').findAll('button')
      expect(modeButtons.map(button => button.text())).toEqual(['standard', 'team'])
      await modeButtons[1].trigger('click')
      await wrapper.get('form#edit-account-form').trigger('submit.prevent')

      expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
        account_mode: 'team',
        // 自定义端点与规则不是上一模式的默认值，切换模式时保留。
        api_base_urls: {
          chat_completions: 'https://relay.example.com/v1',
          anthropic: 'https://relay.example.com'
        },
        protocol_rules: [{ pattern: 'custom-*', protocol: 'anthropic' }]
      })
    })
  })

  it('preserves adaptive Kimi Responses endpoint on submit', async () => {
    const account = buildAccount()
    account.platform = 'kimi'
    account.credentials = {
      api_key: 'sk-kimi',
      account_mode: 'payg',
      api_protocol: 'adaptive',
      base_url: 'https://api.moonshot.cn/v1',
      api_base_urls: {
        chat_completions: 'https://api.moonshot.cn/v1',
        anthropic: 'https://api.moonshot.cn/anthropic',
        responses: 'https://api.moonshot.cn/v1'
      }
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      account_mode: 'payg',
      api_protocol: 'adaptive',
      base_url: 'https://api.moonshot.cn/v1',
      api_base_urls: {
        chat_completions: 'https://api.moonshot.cn/v1',
        anthropic: 'https://api.moonshot.cn/anthropic',
        responses: 'https://api.moonshot.cn/v1'
      }
    })
  })

  it('preserves adaptive GLM endpoints on submit', async () => {
    const account = buildAccount()
    account.platform = 'zhipu'
    account.credentials = {
      api_key: 'sk-glm',
      account_mode: 'coding',
      api_protocol: 'adaptive',
      base_url: 'https://open.bigmodel.cn/api/coding/paas/v4',
      api_base_urls: {
        chat_completions: 'https://open.bigmodel.cn/api/coding/paas/v4',
        anthropic: 'https://open.bigmodel.cn/api/anthropic'
      }
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      account_mode: 'coding',
      api_protocol: 'adaptive',
      base_url: 'https://open.bigmodel.cn/api/coding/paas/v4',
      api_base_urls: {
        chat_completions: 'https://open.bigmodel.cn/api/coding/paas/v4',
        anthropic: 'https://open.bigmodel.cn/api/anthropic'
      }
    })
  })

  it.each([
    ['explicit Chat Completions', 'chat_completions'],
    ['legacy missing protocol', undefined]
  ])('preserves a custom CN relay for %s accounts', async (_name, storedProtocol) => {
    const account = buildAccount()
    account.platform = 'zhipu'
    account.credentials = {
      api_key: 'sk-glm',
      account_mode: 'payg',
      base_url: 'https://relay.example.com/v1'
    }
    if (storedProtocol) {
      account.credentials.api_protocol = storedProtocol
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const submittedCredentials = updateAccountMock.mock.calls[0]?.[1]?.credentials
    expect(submittedCredentials).toMatchObject({
      account_mode: 'payg',
      api_protocol: 'chat_completions',
      base_url: 'https://relay.example.com/v1'
    })
    expect(submittedCredentials).not.toHaveProperty('api_base_urls')
  })

  it('uses the legacy base_url when adaptive endpoints are missing', async () => {
    const account = buildAccount()
    account.platform = 'zhipu'
    account.credentials = {
      api_key: 'sk-glm',
      account_mode: 'payg',
      api_protocol: 'adaptive',
      base_url: 'https://relay.example.com/v1',
      api_base_urls: {
        chat_completions: '   '
      }
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      api_protocol: 'adaptive',
      base_url: 'https://relay.example.com/v1',
      api_base_urls: {
        chat_completions: 'https://relay.example.com/v1',
        anthropic: 'https://open.bigmodel.cn/api/anthropic'
      }
    })
  })

  it('carries a fixed Chat relay into Adaptive when the user switches protocols', async () => {
    const account = buildAccount()
    account.platform = 'zhipu'
    account.credentials = {
      api_key: 'sk-glm',
      account_mode: 'payg',
      api_protocol: 'chat_completions',
      base_url: 'https://relay.example.com/v1'
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    const adaptiveButton = wrapper
      .findAll('button')
      .find(button => button.text().includes('admin.accounts.cnProviders.apiProtocol.adaptive'))
    expect(adaptiveButton).toBeDefined()
    await adaptiveButton!.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      api_protocol: 'adaptive',
      base_url: 'https://relay.example.com/v1',
      api_base_urls: {
        chat_completions: 'https://relay.example.com/v1'
      }
    })
  })

  it.each([
    {
      name: 'Anthropic',
      platform: 'zhipu',
      protocol: 'anthropic',
      baseUrl: 'https://relay.example.com/anthropic',
      expectedBaseUrl: 'https://open.bigmodel.cn/api/paas/v4',
      expectedProtocolUrls: {
        chat_completions: 'https://open.bigmodel.cn/api/paas/v4',
        anthropic: 'https://relay.example.com/anthropic'
      }
    },
    {
      name: 'Responses',
      platform: 'deepseek',
      protocol: 'responses',
      baseUrl: 'https://relay.example.com/responses',
      expectedBaseUrl: 'https://api.deepseek.com',
      expectedProtocolUrls: {
        chat_completions: 'https://api.deepseek.com',
        anthropic: 'https://api.deepseek.com/anthropic',
        responses: 'https://relay.example.com/responses'
      }
    }
  ])('keeps a fixed $name relay in its protocol slot when switching to Adaptive', async (testCase) => {
    const account = buildAccount()
    account.platform = testCase.platform
    account.credentials = {
      api_key: 'sk-cn',
      account_mode: 'payg',
      api_protocol: testCase.protocol,
      base_url: testCase.baseUrl
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    const adaptiveButton = wrapper
      .findAll('button')
      .find(button => button.text().includes('admin.accounts.cnProviders.apiProtocol.adaptive'))
    expect(adaptiveButton).toBeDefined()
    await adaptiveButton!.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      api_protocol: 'adaptive',
      base_url: testCase.expectedBaseUrl,
      api_base_urls: testCase.expectedProtocolUrls
    })
  })

  it('preserves model mappings when editing the whitelist', async () => {
    const account = buildAccount()
    account.credentials.model_mapping = {
      'gpt-5.2': 'gpt-5.2',
      'gpt-latest': 'gpt-5.2'
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    expect(wrapper.get('[data-testid="model-whitelist-value"]').text()).toBe('gpt-5.2')

    await wrapper.get('[data-testid="rewrite-to-snapshot"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.model_mapping).toEqual({
      'gpt-5.2-2025-12-11': 'gpt-5.2-2025-12-11',
      'gpt-latest': 'gpt-5.2'
    })
  })

  it('submits OpenAI compact mode and compact-only model mapping', async () => {
    const account = buildAccount()
    account.extra = {
      openai_compact_mode: 'force_on'
    }
    account.credentials = {
      ...account.credentials,
      compact_model_mapping: {
        'gpt-5.4': 'gpt-5.4-openai-compact'
      }
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_compact_mode).toBe('force_on')
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.compact_model_mapping).toEqual({
      'gpt-5.4': 'gpt-5.4-openai-compact'
    })
  })

  it('loads and submits the per-account OpenAI long-context billing toggle', async () => {
    const account = buildAccount()
    account.extra = {
      openai_long_context_billing_enabled: true
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="openai-long-context-billing-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('true')

    await toggle.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_long_context_billing_enabled).toBe(false)
  })

  it('loads and clears the OAuth-only Codex namespace flatten toggle', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {
      openai_responses_flatten_namespaces: true
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="edit-openai-flatten-namespaces-toggle"]')

    // 关闭后应从 extra 中删除该键，而不是写入 false
    await toggle.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty(
      'openai_responses_flatten_namespaces'
    )
  })

  it('submits the Codex namespace flatten toggle when switched on', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="edit-openai-flatten-namespaces-toggle"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_responses_flatten_namespaces).toBe(
      true
    )
  })

  it('loads the Codex request compression toggle and writes false when it is cleared', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { codex_request_compression: true }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="edit-codex-request-compression-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('true')

    await toggle.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_request_compression).toBe(false)
  })

  it('submits the Codex request compression toggle when switched on', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="edit-codex-request-compression-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('false')

    await toggle.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_request_compression).toBe(true)
  })

  it('omits the Codex request compression toggle for OpenAI API key accounts', async () => {
    const account = buildAccount()
    account.type = 'apikey'
    const wrapper = mountModal(account)

    expect(wrapper.find('[data-testid="edit-codex-request-compression-toggle"]').exists()).toBe(false)
  })

  it('toggles the API-key-only raw relay switch in extra', async () => {
    const account = buildAccount()
    account.type = 'apikey'
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="edit-openai-raw-relay-toggle"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_raw_relay).toBe(true)

    account.extra = { openai_raw_relay: true }
    updateAccountMock.mockReset()
    updateAccountMock.mockResolvedValue(account)
    const enabled = mountModal(account)
    // 关闭后删键，不写 false
    await enabled.get('[data-testid="edit-openai-raw-relay-toggle"]').trigger('click')
    await enabled.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_raw_relay')

    const oauth = buildAccount()
    oauth.type = 'oauth'
    expect(mountModal(oauth).find('[data-testid="edit-openai-raw-relay-toggle"]').exists()).toBe(false)
  })

  it('writes the upstream request id header into extra only when it changes', async () => {
    const account = buildAccount()
    account.extra = { openai_compact_mode: 'force_on' }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const untouched = mountModal(account)
    await untouched.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.upstream_request_id_header).toBeUndefined()

    updateAccountMock.mockClear()
    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="upstream-request-id-header"]').setValue(' X-Oneapi-Request-Id ')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toMatchObject({
      openai_compact_mode: 'force_on',
      upstream_request_id_header: 'X-Oneapi-Request-Id'
    })
  })

  it('removes the upstream request id header from extra when cleared', async () => {
    const account = buildAccount()
    account.extra = { upstream_request_id_header: 'X-Request-ID' }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    expect((wrapper.get('[data-testid="upstream-request-id-header"]').element as HTMLInputElement).value).toBe('X-Request-ID')
    await wrapper.get('[data-testid="upstream-request-id-header"]').setValue('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toBeDefined()
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('upstream_request_id_header')
  })

  // 网关池：配置全在账号级（池子的 consumer key 是按账号发的）。
  it('fixes credential isolation and removes pool-recommendation controls and saved switches', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {
      openai_gwpool: true, openai_gwpool_base_url: 'http://127.0.0.1:8099', openai_gwpool_consumer_key: 'offline',
      openai_gwpool_member_isolation: false, openai_gwpool_use_recommended_cooldown: true
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    for (const name of ['member-isolation', 'use-recommendation']) {
      expect(wrapper.find(`[data-testid="edit-openai-gwpool-${name}"]`).exists()).toBe(false)
    }
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(wrapper.get('[data-testid="edit-openai-gwpool-credential-scope"]').text()).toContain('gwpoolCredentialScope')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_member_isolation')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_use_recommended_cooldown')
    wrapper.unmount()
  })

  it.each(['oauth', 'setup-token'])('hides inactive gateway pools and preserves saved settings for %s', async type => {
    const account = buildAccount()
    account.type = type
    account.extra = {
      openai_gwpool: false,
      openai_gwpool_base_url: 'https://pool.example.test',
      openai_gwpool_consumer_key: true,
      openai_gwpool_stop_gateways: 7,
      openai_gwpool_probe_timeout_s: 15,
      openai_gwpool_continuous_wait: true
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-section"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="edit-quality-guard-enabled"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="edit-turn-state-relay-enabled"]').exists()).toBe(true)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toMatchObject(account.extra)
  })

  it('updates the gateway pool config for a previously enabled account', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test' }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    // 保存前可以撤销关闭，不能让开关跟随表单值一起消失。
    await wrapper.get('[data-testid="edit-openai-gwpool-enabled"]').setValue(false)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-base-url"]').exists()).toBe(false)
    await wrapper.get('[data-testid="edit-openai-gwpool-enabled"]').setValue(true)
    await wrapper.get('[data-testid="edit-openai-gwpool-base-url"]').setValue('http://127.0.0.1:8099')
    await wrapper.get('[data-testid="edit-openai-gwpool-consumer-key"]').setValue('ck-fresh')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra?.openai_gwpool).toBe(true)
    expect(extra?.openai_gwpool_base_url).toBe('http://127.0.0.1:8099')
    expect(extra?.openai_gwpool_consumer_key).toBe('ck-fresh')
    await wrapper.setProps({ account: { ...account, id: 2, extra: {} } })
    expect(wrapper.find('[data-testid="edit-openai-gwpool-section"]').exists()).toBe(false)
    updateAccountMock.mockClear()
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(Object.keys(updateAccountMock.mock.calls[0][1].extra).filter(key => key.startsWith('openai_gwpool'))).toEqual([])
  })

  // consumer key 按密码类处理：已存的值后端脱敏成 true，页面不回显，留空 = 不修改。
  // 这里 delete 就会在每次保存账号时把凭据抹掉。
  it('never echoes a saved gateway pool consumer key and keeps it when left blank', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {
      openai_gwpool: true,
      openai_gwpool_base_url: 'http://127.0.0.1:8099',
      openai_gwpool_consumer_key: true // 后端脱敏后的形态
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    const keyInput = wrapper.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-consumer-key"]')
    expect(keyInput.element.type).toBe('password')
    expect(keyInput.element.value).toBe('')
    expect(keyInput.attributes('placeholder')).toBe('admin.accounts.openai.gwpoolConsumerKeyKeep')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).toHaveProperty('openai_gwpool_consumer_key')
    expect(extra?.openai_gwpool_consumer_key).toBe(true)
  })

  it('removes the gateway pool switch from extra when toggled off', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'http://127.0.0.1:8099' }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    const toggle = wrapper.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-enabled"]')
    expect(toggle.element.checked).toBe(true)
    await toggle.setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).not.toHaveProperty('openai_gwpool')
  })

  it('hides the gateway pool section for OpenAI API key accounts', async () => {
    const wrapper = mountModal(buildAccount()) // apikey
    expect(wrapper.find('[data-testid="edit-openai-gwpool-section"]').exists()).toBe(false)
  })

  // 票数上限、档位下拉与异常恢复次数都已删除：预热无条件跑，准备阶段失败票直接换下一张。
  it('has no ticket-count, guard-mode or recovery-attempt knobs', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.0102400.xyz' }
    const wrapper = mountModal(account)
    for (const testid of ['edit-openai-gwpool-warm-tickets', 'edit-openai-gwpool-guard', 'edit-openai-gwpool-prepare-retries']) {
      expect(wrapper.find(`[data-testid="${testid}"]`).exists(), testid).toBe(false)
    }
  })

  // 四个旋钮：留空 = 用后端默认值，所以默认形态下一个键都不该落（避免 extra 堆默认项）。
  it('removes the protection switch and restores protection when saving legacy off settings', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.0102400.xyz',
      openai_gwpool_prewarm: true, openai_gwpool_guard_enabled: false }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-guard-enabled"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-prewarm"]').exists()).toBe(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_guard_enabled')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_prewarm')
  })

  it('writes the gateway pool knobs only when they differ from the defaults', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.0102400.xyz' }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="edit-openai-gwpool-consumer-key"]').setValue('ck-fresh')
    // 「填到 sub2api 里的 base_url」提示：用户踩过 /a/xxxx 个人页面那个坑。
    expect(wrapper.get('[data-testid="edit-openai-gwpool-base-url-hint"]').text()).toBe(
      'admin.accounts.openai.gwpoolBaseUrlDesc'
    )
    expect(wrapper.find('[data-testid="edit-openai-gwpool-steering"]').exists()).toBe(false)
    // 三个「秒」旋钮都要有上限：后端的 time.Duration 在 1e10 秒量级会乘溢出成负数，
    // 本地账本会整体静默失效（与「窗口越大越严」正好相反），取票超时同量级则全量取不到票。
    for (const testid of [
      'edit-openai-gwpool-gateway-window',
      'edit-openai-gwpool-fetch-timeout',
      'edit-openai-gwpool-list-timeout'
    ]) {
      const input = wrapper.get<HTMLInputElement>(`[data-testid="${testid}"]`)
      expect(input.attributes('min')).toBe(testid === 'edit-openai-gwpool-gateway-window' ? '3600' : '1')
      expect(input.attributes('max')).toBe('86400')
    }
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    // 降智防护 2026-10-03 删成零档：下拉和合并前那两个勾选框都不许再出现，只剩一段常驻说明。
    for (const testid of [
      'edit-openai-gwpool-guard',
      'edit-openai-gwpool-state-echo',
      'edit-openai-gwpool-degraded-retry'
    ]) {
      expect(wrapper.find(`[data-testid="${testid}"]`).exists(), testid).toBe(false)
    }
    expect(wrapper.find('[data-testid="edit-openai-gwpool-guard-hint"]').exists()).toBe(false)
    const details = wrapper.get<HTMLDetailsElement>('[data-testid="edit-openai-gwpool-details"]')
    expect(details.element.open).toBe(false)
    expect(details.get('summary').text()).toBe('admin.accounts.openai.gwpoolDetails')
    for (const key of ['gwpoolGatewayWindowDesc', 'gwpoolFetchTimeoutDesc', 'gwpoolListTimeoutDesc']) {
      expect(wrapper.get('[data-testid="edit-openai-gwpool-section"]').text()).toContain(`admin.accounts.openai.${key}`)
    }
    expect(details.text()).toContain('admin.accounts.openai.gwpoolGuardDetails')

    let extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra?.openai_gwpool_base_url).toBe('https://pool.0102400.xyz')
    for (const key of [
      'openai_gwpool_steering',
      'openai_gwpool_prewarm',
      'openai_gwpool_guard',
      'openai_gwpool_state_echo',
      'openai_gwpool_degraded_retries',
      'openai_gwpool_gateway_window_s',
      'openai_gwpool_fetch_timeout_s',
      'openai_gwpool_list_timeout_s'
    ]) {
      expect(extra).not.toHaveProperty(key)
    }

    // 改过的才落键。
    updateAccountMock.mockReset().mockResolvedValue(account)
    await wrapper.get('[data-testid="edit-openai-gwpool-gateway-window"]').setValue('7200')
    await wrapper.get('[data-testid="edit-openai-gwpool-fetch-timeout"]').setValue('20')
    await wrapper.get('[data-testid="edit-openai-gwpool-list-timeout"]').setValue('5')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).not.toHaveProperty('openai_gwpool_steering')
    expect(extra).not.toHaveProperty('openai_gwpool_prewarm')
    expect(extra?.openai_gwpool_gateway_window_s).toBe(7200)
    expect(extra?.openai_gwpool_fetch_timeout_s).toBe(20)
    expect(extra?.openai_gwpool_list_timeout_s).toBe(5)
  })

  it('defaults cooldown resets to 24 hours and persists an explicit zero to disable', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test' }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    const input = wrapper.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-cooldown-reset"]')
    expect(input.element.value).toBe('24')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_gwpool_cooldown_reset_hours).toBe(24)
    updateAccountMock.mockReset().mockResolvedValue(account)
    await input.setValue('24')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_gwpool_cooldown_reset_hours).toBe(24)
    updateAccountMock.mockReset().mockResolvedValue(account)
    await input.setValue('0')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_gwpool_cooldown_reset_hours).toBe(0)
    const reopened = mountModal({ ...account, extra: { ...account.extra, openai_gwpool_cooldown_reset_hours: 0 } })
    expect(reopened.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-cooldown-reset"]').element.value).toBe('0')
    reopened.unmount()
    updateAccountMock.mockReset().mockResolvedValue(account)
    await input.setValue('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_cooldown_reset_hours')
  })

  it('opts into continuous waiting while retaining recovery settings and removing retired limits', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {
      openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test',
      openai_gwpool_max_wait_s: 90, openai_gwpool_rotation_min_gateways: 5,
      openai_gwpool_resume_gateways: 30
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    const checkbox = wrapper.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-continuous-wait"]')
    expect(checkbox.element.checked).toBe(false)
    await checkbox.setValue(true)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-max-wait"]').exists()).toBe(false)
    expect(wrapper.get<HTMLFieldSetElement>('[data-testid="edit-openai-gwpool-thresholds"]').element.disabled).toBe(true)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toMatchObject({
      openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test',
      openai_gwpool_resume_gateways: 30, openai_gwpool_continuous_wait: true
    })
    updateAccountMock.mockClear()
    await checkbox.setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).not.toHaveProperty('openai_gwpool_continuous_wait')
    expect(extra.openai_gwpool_resume_gateways).toBe(30)
    expect(extra).not.toHaveProperty('openai_gwpool_max_wait_s')
    expect(extra).not.toHaveProperty('openai_gwpool_rotation_min_gateways')
    expect(wrapper.get<HTMLFieldSetElement>('[data-testid="edit-openai-gwpool-thresholds"]').element.disabled).toBe(false)
  })

  it('removes early probing and clears its obsolete saved settings', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {
      openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test',
      openai_gwpool_early_probe_enabled: true, openai_gwpool_early_probe_state: { at: 'old' }
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-early-probe"]').exists()).toBe(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_early_probe_enabled')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_early_probe_state')
  })

  it('removes the rotation switch and its retired shortage threshold', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test' }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-rotation"]').exists()).toBe(false)
    const threshold = '[data-testid="edit-openai-gwpool-rotation-min-gateways"]'
    expect(wrapper.find(threshold).exists()).toBe(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_rotation')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_rotation_min_gateways')
    const saved = mountModal({ ...account, extra: {
      ...account.extra, openai_gwpool_rotation: false, openai_gwpool_rotation_min_gateways: 4
    } })
    expect(saved.find('[data-testid="edit-openai-gwpool-rotation"]').exists()).toBe(false)
    expect(saved.find(threshold).exists()).toBe(false)
    updateAccountMock.mockReset().mockResolvedValue(account)
    await saved.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_rotation_min_gateways')
    updateAccountMock.mockReset().mockResolvedValue(account)
    await saved.get('[data-testid="edit-openai-gwpool-enabled"]').setValue(false)
    await saved.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_rotation')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_rotation_min_gateways')
  })

  it('saves the default5 stop threshold independently from recovery and retired settings', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test',
      openai_gwpool_rotation_min_gateways: 99, openai_gwpool_resume_gateways: 50 }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    const stop = wrapper.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-stop-gateways"]')
    expect(stop.element.value).toBe('')
    expect(stop.attributes('placeholder')).toBe('5')
    await stop.setValue('8')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    let extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra?.openai_gwpool_stop_gateways).toBe(8)
    expect(extra?.openai_gwpool_resume_gateways).toBe(50)
    expect(extra).not.toHaveProperty('openai_gwpool_rotation_min_gateways')
    updateAccountMock.mockReset().mockResolvedValue(account)
    await stop.setValue('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).not.toHaveProperty('openai_gwpool_stop_gateways')
    expect(extra?.openai_gwpool_resume_gateways).toBe(50)
    const loaded = mountModal({ ...account, extra: { ...account.extra, openai_gwpool_stop_gateways: 7, openai_gwpool_continuous_wait: true } })
    expect(loaded.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-stop-gateways"]').element.value).toBe('7')
    expect(loaded.get('[data-testid="edit-openai-gwpool-thresholds"]').attributes('disabled')).toBeDefined()
    loaded.unmount()
    wrapper.unmount()
  })

  it('keeps default50 recovery independent from retired stop settings and saves overrides', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test',
      openai_gwpool_rotation_min_gateways: 10 }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    const recovery = wrapper.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-resume-gateways"]')
    expect(recovery.element.value).toBe('')
    expect(recovery.attributes('placeholder')).toBe('50')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_rotation_min_gateways')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_resume_gateways')
    updateAccountMock.mockReset().mockResolvedValue(account)
    await recovery.setValue('60')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_gwpool_resume_gateways).toBe(60)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_rotation_min_gateways')
    updateAccountMock.mockReset().mockResolvedValue(account)
    await recovery.setValue('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_resume_gateways')
    wrapper.unmount()
  })

  it('removes aggregate wait settings without altering per-operation timeouts', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test',
      openai_gwpool_auto_wait: false, openai_gwpool_max_wait_s: 600, openai_gwpool_fetch_timeout_s: 12 }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-auto-wait"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-max-wait"]').exists()).toBe(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    const savedExtra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(savedExtra).not.toHaveProperty('openai_gwpool_auto_wait')
    expect(savedExtra).not.toHaveProperty('openai_gwpool_max_wait_s')
    expect(savedExtra?.openai_gwpool_fetch_timeout_s).toBe(12)
    const loaded = mountModal({ ...account, extra: savedExtra })
    expect(loaded.find('[data-testid="edit-openai-gwpool-max-wait"]').exists()).toBe(false)
    updateAccountMock.mockReset().mockResolvedValue(account)
    await loaded.get('form#edit-account-form').trigger('submit.prevent')
    const disabled = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(disabled).not.toHaveProperty('openai_gwpool_auto_wait')
    expect(disabled).not.toHaveProperty('openai_gwpool_max_wait_s')
  })

  it('removes probe-model selection and restores Luna when saving legacy business selection', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test',
      openai_gwpool_probe_model: 'business' }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    expect(wrapper.find('[data-testid="edit-openai-gwpool-probe-model"]').exists()).toBe(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_probe_model')
  })

  it('saves ticket timeout independently and restores defaults on clear or account switch', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test' }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    const timeout = wrapper.get<HTMLInputElement>('[data-testid="edit-openai-gwpool-probe-timeout"]')
    expect(timeout.attributes('placeholder')).toBe('10')
    expect(timeout.attributes('min')).toBe('1')
    expect(timeout.attributes('max')).toBe('120')
    await timeout.setValue(10)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra?.openai_gwpool_probe_timeout_s).toBe(10)
    expect(extra).not.toHaveProperty('openai_gwpool_max_wait_s')
    await wrapper.setProps({ account: { ...account, id: 99, extra } })
    expect(timeout.element.value).toBe('10')
    await timeout.setValue('')
    updateAccountMock.mockClear()
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_probe_timeout_s')
    await wrapper.setProps({ account: { ...account, id: 100, extra: account.extra } })
    expect(timeout.element.value).toBe('')
    await timeout.setValue(10)
    await wrapper.get('[data-testid="edit-openai-gwpool-enabled"]').setValue(false)
    updateAccountMock.mockClear()
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_gwpool_probe_timeout_s')
    wrapper.unmount()
  })

  // 已存的旋钮要回显；清空输入框 = 回到默认值 = 把键删掉。
  it('loads stored gateway pool knobs and drops them when cleared', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {
      openai_gwpool: true,
      openai_gwpool_base_url: 'https://pool.0102400.xyz',
      // 这两个键 2026-10-02 删掉了，老账号 extra 里还留着 ⇒ 保存时要顺手清掉。
      openai_gwpool_all_models: true,
      openai_gwpool_renew: true,
      openai_gwpool_steering: false,
      openai_gwpool_state_echo: false,
      openai_gwpool_degraded_retries: 0,
      openai_gwpool_gateway_window_s: 3600,
      openai_gwpool_fetch_timeout_s: 15,
      openai_gwpool_list_timeout_s: 3
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)
    // 覆写范围恒为推理面、续期已删 ⇒ 这两个勾选框不许再出现。
    for (const testid of ['edit-openai-gwpool-all-models', 'edit-openai-gwpool-renew']) {
      expect(wrapper.find(`[data-testid="${testid}"]`).exists(), testid).toBe(false)
    }
    expect(wrapper.find('[data-testid="edit-openai-gwpool-steering"]').exists()).toBe(false)
    expect(
      (wrapper.get('[data-testid="edit-openai-gwpool-gateway-window"]').element as HTMLInputElement).value
    ).toBe('3600')
    expect(
      (wrapper.get('[data-testid="edit-openai-gwpool-fetch-timeout"]').element as HTMLInputElement).value
    ).toBe('15')
    expect(
      (wrapper.get('[data-testid="edit-openai-gwpool-list-timeout"]').element as HTMLInputElement).value
    ).toBe('3')

    await wrapper.get('[data-testid="edit-openai-gwpool-gateway-window"]').setValue('')
    await wrapper.get('[data-testid="edit-openai-gwpool-fetch-timeout"]').setValue('')
    await wrapper.get('[data-testid="edit-openai-gwpool-list-timeout"]').setValue('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).not.toHaveProperty('openai_gwpool_gateway_window_s')
    expect(extra).not.toHaveProperty('openai_gwpool_fetch_timeout_s')
    expect(extra).not.toHaveProperty('openai_gwpool_list_timeout_s')
    // 已删的两个键不许被原样写回库里。
    expect(extra).not.toHaveProperty('openai_gwpool_all_models')
    expect(extra).not.toHaveProperty('openai_gwpool_renew')
    // 降智防护的三个档位键 2026-10-03 全删了 ⇒ 保存时一并清掉，一个都不许写回库里。
    // 这一条承重：这个号的 extra 里**存着** state_echo:false（它当初刻意把检测关了），
    // 原样写回去等于把一个死键永久留在库里，而回滚到老后端时它会重新生效。
    for (const key of [
      'openai_gwpool_guard',
      'openai_gwpool_state_echo',
      'openai_gwpool_degraded_retries',
      'openai_gwpool_steering'
    ]) {
      expect(extra, key).not.toHaveProperty(key)
    }
  })

  it('drops every retired gateway pool key on save, whether the pool is on or off', async () => {
    const retired = [
      'openai_gwpool_all_models', 'openai_gwpool_renew', 'openai_gwpool_steering', 'openai_gwpool_auto_wait',
      'openai_gwpool_warm_tickets', 'openai_gwpool_max_wait_s', 'openai_gwpool_use_recommended_cooldown',
      'openai_gwpool_member_isolation', 'openai_gwpool_early_probe_enabled', 'openai_gwpool_early_probe_state',
      'openai_gwpool_prewarm', 'openai_gwpool_rotation', 'openai_gwpool_rotation_min_gateways',
      'openai_gwpool_probe_model', 'openai_gwpool_guard_enabled', 'openai_gwpool_guard',
      'openai_gwpool_state_echo', 'openai_gwpool_degraded_retries'
    ]
    for (const enabled of [true, false]) {
      const account = buildAccount()
      account.type = 'oauth'
      account.extra = {
        openai_gwpool: true, openai_gwpool_base_url: 'https://pool.example.test',
        ...Object.fromEntries(retired.map(key => [key, 1]))
      }
      updateAccountMock.mockReset().mockResolvedValue(account)
      checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
      const wrapper = mountModal(account)
      if (!enabled) await wrapper.get('[data-testid="edit-openai-gwpool-enabled"]').setValue(false)
      await wrapper.get('form#edit-account-form').trigger('submit.prevent')
      const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
      expect(extra?.openai_gwpool_base_url).toBe('https://pool.example.test')
      for (const key of retired) expect(extra, `${key} (pool ${enabled ? 'on' : 'off'})`).not.toHaveProperty(key)
      wrapper.unmount()
    }
  })

  // 配置错误的报错走 reason code → i18n 命名空间（文案本体由 gwpoolLocales.spec.ts 钉）。
  // 这个 spec 的 t 桩把任何 key 原样回传，所以这里只能钉「没有映射时仍回落后端原串」，
  // 也就是接 i18n 之前的行为不许丢。
  it('keeps the backend message when no localized gateway pool mapping resolves', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = { openai_gwpool: true, openai_gwpool_base_url: 'https://pool.0102400.xyz' }
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    updateAccountMock.mockReset().mockRejectedValue({
      reason: 'GWPOOL_CONSUMER_KEY_REQUIRED',
      message: 'account 1 enables openai_gwpool so openai_gwpool_consumer_key must be set'
    })

    const wrapper = mountModal(account)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(showErrorMock).toHaveBeenCalledWith(
      'account 1 enables openai_gwpool so openai_gwpool_consumer_key must be set'
    )
  })

  // turn-state 的接管/覆写/猎手/恢复探测界面都已删（2026-09-21 起手段全灭），只剩读数。
  it('no longer renders any turn-state controls', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    const wrapper = mountModal(account)
    for (const testid of [
      'edit-openai-turn-state-deprecated',
      'edit-openai-turn-state-auto',
      'edit-openai-turn-state-override',
      'edit-openai-turn-state-hunter',
      'edit-openai-turn-state-hunter-section',
      'edit-openai-turn-state-hunter-hold',
      'edit-openai-turn-state-recovery'
    ]) {
      expect(wrapper.find(`[data-testid="${testid}"]`).exists()).toBe(false)
    }
  })

  it('writes images_url_to_b64_json into extra when toggled on', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="openai-images-url-to-b64-json-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('false')
    await toggle.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.images_url_to_b64_json).toBe(true)
  })

  it('removes images_url_to_b64_json from extra when toggled off', async () => {
    const account = buildAccount()
    account.extra = { images_url_to_b64_json: true }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="openai-images-url-to-b64-json-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('true')
    await toggle.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toBeDefined()
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('images_url_to_b64_json')
  })

  it('writes restricted image size tiers into extra', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="openai-image-size-tier-1K"]').setValue(false)
    await wrapper.get('[data-testid="openai-image-size-tier-2K"]').setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_image_size_tiers).toEqual(['4K'])
  })

  it('removes image size tiers from extra when every tier is selected again', async () => {
    const account = buildAccount()
    account.extra = { openai_image_size_tiers: ['1K', '2K'] }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const tier4K = wrapper.get('[data-testid="openai-image-size-tier-4K"]')
    expect((tier4K.element as HTMLInputElement).checked).toBe(false)
    await tier4K.setValue(true)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toBeDefined()
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_image_size_tiers')
  })

  it('hides the Codex namespace flatten toggle for non-OAuth OpenAI accounts', async () => {
    const account = buildAccount()
    const wrapper = mountModal(account)

    expect(wrapper.find('[data-testid="edit-openai-flatten-namespaces-toggle"]').exists()).toBe(
      false
    )
  })

  it('defaults legacy OpenAI accounts to long-context billing disabled', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="openai-long-context-billing-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('false')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_long_context_billing_enabled).toBe(false)
  })

  it('does not render or submit the long-context billing toggle for Spark shadow accounts', async () => {
    const account = buildOpenAISparkShadowAccount()
    account.extra = {
      openai_long_context_billing_enabled: false
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    expect(wrapper.find('[data-testid="openai-long-context-billing-toggle"]').exists()).toBe(false)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty(
      'openai_long_context_billing_enabled'
    )
  })

  it('preserves an explicit OpenAI long-context billing opt-out', async () => {
    const account = buildAccount()
    account.extra = {
      openai_long_context_billing_enabled: false
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="openai-long-context-billing-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('false')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_long_context_billing_enabled).toBe(false)
  })

  it.each([undefined, false, 'true', 1])('keeps upstream recording off for non-true opt-in %s', async (value) => {
    const account = buildAccount()
    account.extra = { openai_upstream_recording_enabled: value }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)
    expect(wrapper.get<HTMLInputElement>('[data-testid="openai-upstream-recording-enabled"]').element.checked).toBe(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_upstream_recording_enabled).toBe(false)
  })

  it('submits independent upstream recording without enabling the gateway pool', async () => {
    const account = buildAccount()
    account.extra = {}
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="openai-upstream-recording-enabled"]').setValue(true)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_upstream_recording_enabled).toBe(true)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_gwpool).not.toBe(true)
  })

  it('loads enabled upstream recording and allows explicit disable', async () => {
    const account = buildOpenAIOAuthParentAccount()
    account.extra = { openai_upstream_recording_enabled: true }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)
    expect(wrapper.get<HTMLInputElement>('[data-testid="openai-upstream-recording-enabled"]').element.checked).toBe(true)
    await wrapper.get('[data-testid="openai-upstream-recording-enabled"]').setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_upstream_recording_enabled).toBe(false)
  })

  it('does not offer OpenAI upstream recording for other providers', () => {
    const wrapper = mountModal(buildGrokOAuthAccount())
    expect(wrapper.find('[data-testid="openai-upstream-recording-enabled"]').exists()).toBe(false)
  })

  it('fails closed for malformed OpenAI long-context billing values', async () => {
    const account = buildAccount()
    account.extra = {
      openai_long_context_billing_enabled: 'false'
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    expect(wrapper.get('[data-testid="openai-long-context-billing-toggle"]').attributes('aria-checked')).toBe('false')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_long_context_billing_enabled).toBe(false)
  })

  it('loads and submits Grok OAuth model mapping edits', async () => {
    const account = buildGrokOAuthAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    expect(wrapper.text()).toContain('Imagine Image')
    expect(wrapper.text()).toContain('Imagine Video')

    const inputWithValue = (value: string) => {
      const input = wrapper
        .findAll('input')
        .find((input) => (input.element as HTMLInputElement).value === value)
      expect(input).toBeTruthy()
      return input!
    }

    await inputWithValue('grok-latest').setValue('grok')
    await inputWithValue('grok-4.3').setValue('grok-build-0.1')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.model_mapping).toEqual({
      grok: 'grok-build-0.1'
    })
  })

  it('uses the official xAI base URL when a Grok API-key account omits base_url', async () => {
    const account = buildGrokAPIKeyAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    expect((wrapper.get('input[placeholder="https://api.x.ai/v1"]').element as HTMLInputElement).value)
      .toBe('https://api.x.ai/v1')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.base_url).toBe('https://api.x.ai/v1')
  })

  it('only submits model mapping credentials when saving an OpenAI spark shadow account', async () => {
    authIsSimpleMode.value = false
    const account = buildOpenAISparkShadowAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('[data-testid="set-shadow-group"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const payload = updateAccountMock.mock.calls[0]?.[1]
    expect(payload?.group_ids).toEqual([7])
    expect(payload?.credentials).toEqual({
      model_mapping: {
        'gpt-5.3-codex-spark': 'gpt-5.3-codex-spark'
      },
      compact_model_mapping: {
        'gpt-5.3-codex-spark': 'gpt-5.3-codex-spark-compact'
      }
    })
  })

  it('submits OpenAI APIKey Responses support override mode', async () => {
    const account = buildAccount()
    account.extra = {
      openai_responses_mode: 'force_chat_completions',
      openai_responses_supported: false
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('[data-testid="openai-responses-mode-select"]').setValue('force_responses')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_responses_mode).toBe('force_responses')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_responses_supported).toBe(false)
  })

  it('submits the account upstream billing auto-probe setting', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="upstream-billing-auto-probe"]')
    expect(toggle.attributes('aria-checked')).toBe('false')

    await toggle.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.upstream_billing_probe_enabled).toBe(true)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty(
      'upstream_billing_probe_enabled'
    )
  })

  it('exposes the upstream billing auto-probe toggle for non-OpenAI API-key accounts', async () => {
    // 探测已放宽到全部 API-key 平台：grok 账号同样能开启并保存。
    const account = buildAccount()
    account.platform = 'grok'
    account.name = 'grok-relay'
    account.credentials = { api_key: 'sk-grok', base_url: 'https://relay.example/v1' }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="upstream-billing-auto-probe"]')
    expect(toggle.attributes('aria-checked')).toBe('false')

    await toggle.trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.upstream_billing_probe_enabled).toBe(true)
  })

  it('opts into group sync independently and clears it when probing stops', async () => {
    const account = buildAccount()
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)
    const group = wrapper.get('[data-testid="upstream-billing-group-sync"]')
    const probe = wrapper.get('[data-testid="upstream-billing-auto-probe"]')
    const rate = wrapper.get('[data-testid="upstream-billing-rate-sync"]')
    expect(group.attributes('aria-checked')).toBe('false')
    await group.trigger('click')
    expect(probe.attributes('aria-checked')).toBe('true')
    expect(rate.attributes('aria-checked')).toBe('false')
    await wrapper.get('form').trigger('submit.prevent')
    expect(updateAccountMock.mock.lastCall?.[1]).toMatchObject({
      upstream_billing_group_sync_enabled: true, upstream_billing_rate_sync_enabled: false
    })
    await probe.trigger('click')
    expect(group.attributes('aria-checked')).toBe('false')
    wrapper.unmount()
  })

  it('enabling rate sync also enables probing and stops submitting a manual rate', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const syncToggle = wrapper.get('[data-testid="upstream-billing-rate-sync"]')
    const probeToggle = wrapper.get('[data-testid="upstream-billing-auto-probe"]')
    const rateInput = wrapper.get<HTMLInputElement>('[data-testid="account-rate-multiplier"]')
    expect(syncToggle.attributes('aria-checked')).toBe('false')
    expect(probeToggle.attributes('aria-checked')).toBe('false')
    expect(rateInput.element.disabled).toBe(false)
    expect(wrapper.text()).toContain('admin.accounts.billingRateMultiplierHint')
    expect(wrapper.text()).not.toContain('admin.accounts.upstreamBilling.syncRateManagedHint')

    await syncToggle.trigger('click')
    expect(syncToggle.attributes('aria-checked')).toBe('true')
    expect(probeToggle.attributes('aria-checked')).toBe('true')
    expect(rateInput.element.disabled).toBe(true)
    expect(wrapper.text()).toContain('admin.accounts.upstreamBilling.syncRateManagedHint')
    expect(wrapper.text()).not.toContain('admin.accounts.billingRateMultiplierHint')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    const payload = updateAccountMock.mock.calls[0]?.[1]
    expect(payload?.upstream_billing_probe_enabled).toBe(true)
    expect(payload?.upstream_billing_rate_sync_enabled).toBe(true)
    expect(payload).not.toHaveProperty('rate_multiplier')
  })

  it('disabling probing also disables rate sync and restores manual rate editing', async () => {
    const account = buildAccount()
    account.extra = {
      upstream_billing_probe_enabled: true,
      upstream_billing_rate_sync_enabled: true
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const syncToggle = wrapper.get('[data-testid="upstream-billing-rate-sync"]')
    const probeToggle = wrapper.get('[data-testid="upstream-billing-auto-probe"]')
    const rateInput = wrapper.get<HTMLInputElement>('[data-testid="account-rate-multiplier"]')
    expect(syncToggle.attributes('aria-checked')).toBe('true')
    expect(rateInput.element.disabled).toBe(true)

    await probeToggle.trigger('click')
    expect(probeToggle.attributes('aria-checked')).toBe('false')
    expect(syncToggle.attributes('aria-checked')).toBe('false')
    expect(rateInput.element.disabled).toBe(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    const payload = updateAccountMock.mock.calls[0]?.[1]
    expect(payload?.upstream_billing_probe_enabled).toBe(false)
    expect(payload?.upstream_billing_rate_sync_enabled).toBe(false)
    expect(payload?.rate_multiplier).toBe(1)
  })

  it('disabling only rate sync keeps automatic probing enabled', async () => {
    const account = buildAccount()
    account.extra = {
      upstream_billing_probe_enabled: true,
      upstream_billing_rate_sync_enabled: true
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="upstream-billing-rate-sync"]').trigger('click')
    expect(wrapper.get('[data-testid="upstream-billing-auto-probe"]').attributes('aria-checked')).toBe(
      'true'
    )
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    const payload = updateAccountMock.mock.calls[0]?.[1]
    expect(payload?.upstream_billing_probe_enabled).toBe(true)
    expect(payload?.upstream_billing_rate_sync_enabled).toBe(false)
    expect(payload?.rate_multiplier).toBe(1)
  })

  it('clears OpenAI APIKey Responses override when set back to auto', async () => {
    const account = buildAccount()
    account.extra = {
      openai_responses_mode: 'force_chat_completions',
      openai_responses_supported: true
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('[data-testid="openai-responses-mode-select"]').setValue('auto')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_responses_mode')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_responses_supported).toBe(true)
  })

  it('submits OpenAI APIKey endpoint capabilities from credentials', async () => {
    const account = buildAccount()
    account.credentials.openai_capabilities = ['chat_completions']
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    expect(wrapper.findAll('input[type="checkbox"]').some((input) => (input.element as HTMLInputElement).checked)).toBe(true)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.openai_capabilities).toEqual([
      'chat_completions'
    ])
  })

	it('submits OpenAI quota auto-pause thresholds in extra', async () => {
	  const account = buildAccount()
	  account.extra = {
		auto_pause_5h_threshold: 0.9,
		auto_pause_7d_threshold: 0.8
	  }
	  updateAccountMock.mockReset()
	  checkMixedChannelRiskMock.mockReset()
	  checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
	  updateAccountMock.mockResolvedValue(account)

	  const wrapper = mountModal(account)

	  await wrapper.get('[data-testid="auto-pause-5h-threshold"]').setValue('95')
	  await wrapper.get('[data-testid="auto-pause-7d-threshold"]').setValue('96')
	  await wrapper.get('form#edit-account-form').trigger('submit.prevent')

	  expect(updateAccountMock).toHaveBeenCalledTimes(1)
	  expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.auto_pause_5h_threshold).toBe(0.95)
	  expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.auto_pause_7d_threshold).toBe(0.96)
	})

	it('submits OpenAI extra settings for cpr accounts', async () => {
	  // 回归：cpr 走不进那个写 updatePayload.extra 的分支时，自动暂停阈值的控件
	  // 照常显示、能改、保存提示成功，但 extra 从头到尾没被赋值——重开弹窗全空，
	  // 额度打满后账号继续被调度直到上游 429。回填与写入必须共用同一个判定。
	  const account = buildAccount()
	  account.type = 'cpr'
	  account.credentials = {
	    base_url: 'http://127.0.0.1:18081',
	    api_key: 'sk_cpr',
	    admin_base_url: 'http://127.0.0.1:18081',
	    admin_api_key: 'admin_cpr',
	    cpr_account_id: 'acct_0199c0ffee'
	  }
	  account.extra = { auto_pause_5h_threshold: 0.9 }
	  updateAccountMock.mockReset()
	  checkMixedChannelRiskMock.mockReset()
	  checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
	  updateAccountMock.mockResolvedValue(account)

	  const wrapper = mountModal(account)

	  // 回填：cpr 也要读得出已有的阈值，否则会出现「保存后一刷新变默认值」。
	  expect(
	    wrapper.get<HTMLInputElement>('[data-testid="auto-pause-5h-threshold"]').element.value
	  ).toBe('90')

	  await wrapper.get('[data-testid="auto-pause-5h-threshold"]').setValue('95')
	  await wrapper.get('[data-testid="auto-pause-7d-threshold"]').setValue('80')
	  await wrapper.get('form#edit-account-form').trigger('submit.prevent')

	  expect(updateAccountMock).toHaveBeenCalledTimes(1)
	  const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
	  expect(extra?.auto_pause_5h_threshold).toBe(0.95)
	  expect(extra?.auto_pause_7d_threshold).toBe(0.8)
	  // 同一个门控放开的另外两项也必须落库。
	  expect(extra).toHaveProperty('openai_long_context_billing_enabled')
	  // 自动透传与 WS 模式对 cpr 后端硬返回 false，不得因此被写进来。
	  expect(extra).not.toHaveProperty('openai_passthrough')
	  expect(extra).not.toHaveProperty('openai_oauth_responses_websockets_v2_mode')
	  expect(extra).not.toHaveProperty('openai_apikey_responses_websockets_v2_mode')
	})

	it('submits OpenAI quota auto-pause disable flag in extra', async () => {
	  // Toggling the per-account disable flag must persist as auto_pause_5h_disabled
	  // so an admin can exempt one account from auto-pause even when a global default
	  // threshold is configured (otherwise leaving the threshold blank would silently
	  // fall back to the global default).
	  const account = buildAccount()
	  updateAccountMock.mockReset()
	  checkMixedChannelRiskMock.mockReset()
	  checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
	  updateAccountMock.mockResolvedValue(account)

	  const wrapper = mountModal(account)

	  await wrapper.get('[data-testid="auto-pause-5h-disabled"]').trigger('click')
	  await wrapper.get('form#edit-account-form').trigger('submit.prevent')

	  expect(updateAccountMock).toHaveBeenCalledTimes(1)
	  expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.auto_pause_5h_disabled).toBe(true)
	  expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.auto_pause_7d_disabled).toBeUndefined()
	})

  it('preserves Seedance when exactly two endpoint capabilities are selected', async () => {
    const account = buildAccount()
    account.credentials.openai_capabilities = ['chat_completions', 'seedance']
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)
    expect(wrapper.get<HTMLInputElement>('[data-testid="openai-endpoint-capability-seedance"]').element.checked).toBe(true)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.openai_capabilities).toEqual(['chat_completions', 'seedance'])
  })

  it('keeps at least one OpenAI APIKey endpoint capability selected', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    const chatCheckbox = wrapper.get<HTMLInputElement>(
      '[data-testid="openai-endpoint-capability-chat_completions"]'
    )
    const embeddingsCheckbox = wrapper.get<HTMLInputElement>(
      '[data-testid="openai-endpoint-capability-embeddings"]'
    )

    expect(chatCheckbox.element.checked).toBe(true)
    expect(embeddingsCheckbox.element.checked).toBe(true)

    await embeddingsCheckbox.setValue(false)

    expect(chatCheckbox.element.checked).toBe(true)
    expect(embeddingsCheckbox.element.checked).toBe(false)

    await chatCheckbox.setValue(false)

    expect(chatCheckbox.element.checked).toBe(true)
    expect(embeddingsCheckbox.element.checked).toBe(false)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.openai_capabilities).toEqual([
      'chat_completions'
    ])
  })

  it('disables text generation protocol when only embeddings requests are accepted', async () => {
    const account = buildAccount()
    account.credentials.openai_capabilities = ['embeddings']
    account.extra = {
      openai_responses_mode: 'force_responses',
      openai_responses_supported: true
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    const responsesModeSelect = wrapper.get<HTMLSelectElement>(
      '[data-testid="openai-responses-mode-select"]'
    )

    expect(responsesModeSelect.element.disabled).toBe(true)
    expect(wrapper.find('[data-testid="openai-responses-mode-not-applicable"]').exists()).toBe(true)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.openai_capabilities).toEqual([
      'embeddings'
    ])
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('openai_responses_mode')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_responses_supported).toBe(true)
  })

  it('submits Codex image tool force-inject mode as bridge override', async () => {
    const account = buildAccount()
    account.extra = {
      codex_image_generation_bridge: false,
      codex_image_generation_bridge_enabled: true
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    expect(wrapper.text()).toContain('admin.accounts.openai.codexImageTool')
    expect(wrapper.text()).toContain('admin.accounts.openai.codexImageToolDesc')
    expect(wrapper.text()).toContain('admin.accounts.openai.codexImageToolEnabledDesc')

    await wrapper.get('button[data-testid="codex-image-tool-enabled"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_image_generation_bridge).toBe(true)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_image_generation_bridge_enabled')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_image_generation_explicit_tool_policy')
  })

  it('submits Codex image tool no-injection mode without strip policy', async () => {
    const account = buildAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('button[data-testid="codex-image-tool-disabled"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_image_generation_bridge).toBe(false)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_image_generation_explicit_tool_policy')
  })

  it('submits Codex image tool block mode as strip policy and clears bridge override', async () => {
    const account = buildAccount()
    account.extra = {
      codex_image_generation_bridge: true
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    expect(wrapper.text()).toContain('admin.accounts.openai.codexImageToolBlock')
    expect(wrapper.text()).toContain('admin.accounts.openai.codexImageToolBlockDesc')

    await wrapper.get('button[data-testid="codex-image-tool-block"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_image_generation_explicit_tool_policy).toBe('strip')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_image_generation_bridge')
  })

  it('loads strip policy as block mode and clears both keys when reset to inherit', async () => {
    const account = buildAccount()
    account.extra = {
      codex_image_generation_explicit_tool_policy: 'strip'
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('button[data-testid="codex-image-tool-inherit"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_image_generation_explicit_tool_policy')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_image_generation_bridge')
  })

  it('hydrates and submits Codex video_read bridge modes for direct OpenAI OAuth accounts', async () => {
    const account = buildAccount()
    account.type = 'oauth'
    account.extra = {
      codex_video_read_bridge_enabled: true,
      openai: { codex_video_read_bridge: false, keep_me: 'ok' }
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    expect(wrapper.text()).toContain('admin.accounts.openai.codexVideoReadBridge')
    expect(wrapper.text()).toContain('admin.accounts.openai.codexVideoReadBridgeBadgeEnabled')

    await wrapper.get('button[data-testid="codex-video-read-bridge-disabled"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_video_read_bridge).toBe(false)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_video_read_bridge_enabled')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai).toEqual({ keep_me: 'ok' })

    updateAccountMock.mockClear()
    await wrapper.get('button[data-testid="codex-video-read-bridge-enabled"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_video_read_bridge).toBe(true)

    updateAccountMock.mockClear()
    await wrapper.get('button[data-testid="codex-video-read-bridge-inherit"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_video_read_bridge')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_video_read_bridge_enabled')
  })

  it('hydrates and submits Codex video_read bridge explicit opt-in for OpenAI API Key accounts', async () => {
    const account = buildAccount()
    account.type = 'apikey'
    account.extra = {
      openai: { codex_video_read_bridge_enabled: true, keep_me: 'ok' }
    }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    expect(wrapper.text()).toContain('admin.accounts.openai.codexVideoReadBridge')
    expect(wrapper.text()).toContain('admin.accounts.openai.codexVideoReadBridgeApiKeyDesc')
    expect(wrapper.text()).toContain('admin.accounts.openai.codexVideoReadBridgeBadgeEnabled')
    expect(wrapper.find('button[data-testid="codex-video-read-bridge-inherit"]').exists()).toBe(false)
    expect(wrapper.find('button[data-testid="codex-video-read-bridge-enabled"]').exists()).toBe(true)
    expect(wrapper.find('button[data-testid="codex-video-read-bridge-disabled"]').exists()).toBe(true)

    await wrapper.get('button[data-testid="codex-video-read-bridge-disabled"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_video_read_bridge')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty('codex_video_read_bridge_enabled')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai).toEqual({ keep_me: 'ok' })

    updateAccountMock.mockClear()
    await wrapper.get('button[data-testid="codex-video-read-bridge-enabled"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.codex_video_read_bridge).toBe(true)
    wrapper.unmount()

    // Unset API key defaults to disabled badge.
    const defaultAPIKey = buildAccount()
    defaultAPIKey.type = 'apikey'
    defaultAPIKey.extra = {}
    const defaultWrapper = mountModal(defaultAPIKey)
    expect(defaultWrapper.text()).toContain('admin.accounts.openai.codexVideoReadBridgeBadgeDisabled')
    defaultWrapper.unmount()
  })

  it('hides Codex video_read bridge control for setup-token and spark shadow accounts', () => {
    const setupTokenWrapper = mountModal(buildOpenAISetupTokenAccount())
    expect(setupTokenWrapper.find('[data-testid="codex-video-read-bridge-enabled"]').exists()).toBe(false)
    setupTokenWrapper.unmount()

    const shadowAccount = buildAccount()
    shadowAccount.parent_account_id = 99
    const shadowWrapper = mountModal(shadowAccount)
    expect(shadowWrapper.find('[data-testid="codex-video-read-bridge-enabled"]').exists()).toBe(false)
    shadowWrapper.unmount()
  })

  it.each(['http_bridge', 'ws_bridge'])('setup-token account can select and submit OAuth WS mode %s', async (mode) => {
    const account = buildOpenAISetupTokenAccount()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('[data-testid="edit-openai-ws-mode-select"]').setValue(mode)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_oauth_responses_websockets_v2_mode).toBe(mode)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_oauth_responses_websockets_v2_enabled).toBe(true)
  })

  it('allows saving apikey account when backend redacted api_key but credentials_status reports it exists', async () => {
    // 新前端 + 新后端：响应已脱敏，credentials 里没有 api_key，credentials_status.has_api_key=true
    const account = buildAccount()
    account.credentials = {
      base_url: 'https://api.openai.com',
      model_mapping: { 'gpt-5.2': 'gpt-5.2' }
    }
    account.credentials_status = { has_api_key: true }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    // 用户未输入新 key 时，payload 不应带 api_key，由后端合并保留旧值
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).not.toHaveProperty('api_key')
  })

  it('allows saving apikey account against legacy backend without credentials_status', async () => {
    // 新前端 + 旧后端：credentials_status 缺失，但 credentials.api_key 仍是明文，应允许保存
    const account = buildAccount()
    // 显式确保没有 credentials_status
    expect(account.credentials_status).toBeUndefined()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    // 旧后端响应未脱敏，原 api_key 会随 currentCredentials 一起传回去（旧行为，等价于无操作）
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.api_key).toBe('sk-test')
  })

  it('blocks apikey save when neither credentials_status nor legacy api_key indicates existence', async () => {
    const account = buildAccount()
    account.credentials = {
      base_url: 'https://api.openai.com'
    }
    // 既没有 credentials_status 也没有旧的 api_key
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).not.toHaveBeenCalled()
  })

  it('allows saving Vertex SA account when backend redacted service_account_json but credentials_status reports it exists', async () => {
    // 新前端 + 新后端：响应已脱敏，credentials 里没有 service_account_json，credentials_status.has_service_account_json=true
    const account = buildVertexAccount()
    account.credentials = {
      project_id: 'demo-project',
      client_email: 'sa@example.iam.gserviceaccount.com',
      location: 'us-central1',
      tier_id: 'vertex'
    }
    account.credentials_status = { has_service_account_json: true }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.project_id).toBe('demo-project')
  })

  it('allows saving Vertex SA account against legacy backend without credentials_status', async () => {
    // 新前端 + 旧后端：credentials_status 缺失，但 credentials.service_account_json 仍是明文，应允许保存
    const account = buildVertexAccount()
    expect(account.credentials_status).toBeUndefined()
    expect(account.credentials.service_account_json).toBeTruthy()
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
  })

  it('shows quota limit card for Vertex SA account and keeps quota limits on save', async () => {
    const account = buildVertexAccount()
    account.extra = { quota_limit: 200, quota_daily_limit: 20, quota_used: 35.5 }
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    expect(wrapper.findComponent({ name: 'QuotaLimitCard' }).exists()).toBe(true)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra?.quota_limit).toBe(200)
    expect(extra?.quota_daily_limit).toBe(20)
    expect(extra?.quota_weekly_limit).toBeUndefined()
  })

  it('blocks Vertex SA save when neither credentials_status nor legacy json indicates existence', async () => {
    const account = buildVertexAccount()
    account.credentials = {
      project_id: 'demo-project',
      client_email: 'sa@example.iam.gserviceaccount.com',
      location: 'us-central1',
      tier_id: 'vertex'
    }
    // 既没有 credentials_status 也没有旧的 service_account_json
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })

    const wrapper = mountModal(account)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).not.toHaveBeenCalled()
  })

  it('loads and submits Antigravity configured project fallback', async () => {
    const account = buildAntigravityAccount('configured-project')
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const input = wrapper.get<HTMLInputElement>('[data-testid="antigravity-project-id-input"]')
    expect(input.element.value).toBe('configured-project')

    await input.setValue('  updated-project  ')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials?.antigravity_project_id).toBe(
      'updated-project'
    )
  })

  it('clears Antigravity configured project fallback when input is empty', async () => {
    const account = buildAntigravityAccount('configured-project')
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const input = wrapper.get<HTMLInputElement>('[data-testid="antigravity-project-id-input"]')

    await input.setValue('')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).not.toHaveProperty(
      'antigravity_project_id'
    )
  })
})

describe('EditAccountModal OpenAI 自动使用重置卡', () => {
  beforeEach(() => {
    authIsSimpleMode.value = true
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
  })

  it('仅对 OpenAI OAuth 母账号显示，默认关闭且阈值为 100/100', () => {
    const parent = mountModal(buildOpenAIOAuthParentAccount())
    expect(parent.find('[data-testid="auto-reset-credit-settings"]').exists()).toBe(true)
    expect((parent.get('[data-testid="auto-reset-credit-5h-threshold"]').element as HTMLInputElement).value).toBe('100')
    expect((parent.get('[data-testid="auto-reset-credit-7d-threshold"]').element as HTMLInputElement).value).toBe('100')
    expect((parent.get('[data-testid="auto-reset-credit-5h-condition"]').element as HTMLInputElement).checked).toBe(true)
    expect((parent.get('[data-testid="auto-reset-credit-7d-condition"]').element as HTMLInputElement).checked).toBe(true)
    expect(parent.get('[data-testid="auto-reset-credit-5h-threshold"]').attributes('disabled')).toBeDefined()
    parent.unmount()

    for (const account of [buildAccount(), buildOpenAISetupTokenAccount(), buildOpenAISparkShadowAccount()]) {
      const wrapper = mountModal(account)
      expect(wrapper.find('[data-testid="auto-reset-credit-settings"]').exists()).toBe(false)
      wrapper.unmount()
    }
  })

  it('独立保存两个阈值，并禁止把运行态回写到管理请求', async () => {
    const account = buildOpenAIOAuthParentAccount()
    account.extra = {
      codex_auto_reset_credit_state: {
        status: 'success',
        trigger_window: '5h',
        available_count: 1
      }
    }
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    await wrapper.get('[data-testid="auto-reset-credit-enabled"]').trigger('click')
    await wrapper.get('[data-testid="auto-reset-credit-5h-threshold"]').setValue('75.5')
    await wrapper.get('[data-testid="auto-reset-credit-7d-threshold"]').setValue('92')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).toMatchObject({
      auto_reset_credit_enabled: true,
      auto_reset_credit_5h_disabled: false,
      auto_reset_credit_7d_disabled: false,
      auto_reset_credit_5h_threshold: 0.755,
      auto_reset_credit_7d_threshold: 0.92
    })
    expect(extra).not.toHaveProperty('codex_auto_reset_credit_state')
    wrapper.unmount()
  })

  it('只选择 7d 时保存触发条件并禁用 5h 阈值', async () => {
    const account = buildOpenAIOAuthParentAccount()
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="auto-reset-credit-enabled"]').trigger('click')
    await wrapper.get('[data-testid="auto-reset-credit-5h-condition"]').setValue(false)
    expect(wrapper.get('[data-testid="auto-reset-credit-5h-threshold"]').attributes('disabled')).toBeDefined()
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toMatchObject({
      auto_reset_credit_enabled: true,
      auto_reset_credit_5h_disabled: true,
      auto_reset_credit_7d_disabled: false,
      auto_reset_credit_7d_threshold: 1
    })
    wrapper.unmount()
  })

  it('开启后不能取消所有触发条件', async () => {
    const wrapper = mountModal(buildOpenAIOAuthParentAccount())
    await wrapper.get('[data-testid="auto-reset-credit-enabled"]').trigger('click')
    await wrapper.get('[data-testid="auto-reset-credit-5h-condition"]').setValue(false)
    await wrapper.get('[data-testid="auto-reset-credit-7d-condition"]').setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).not.toHaveBeenCalled()
    wrapper.unmount()
  })

  it('开启后拒绝超出 0.1–100 范围的任一阈值', async () => {
    const wrapper = mountModal(buildOpenAIOAuthParentAccount())
    await wrapper.get('[data-testid="auto-reset-credit-enabled"]').trigger('click')
    await wrapper.get('[data-testid="auto-reset-credit-5h-threshold"]').setValue('0')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).not.toHaveBeenCalled()
    wrapper.unmount()
  })

  it('取消勾选 5h 时忽略已禁用的 5h 无效草稿并保留原有阈值', async () => {
    const account = buildOpenAIOAuthParentAccount()
    account.extra = {
      auto_reset_credit_enabled: true,
      auto_reset_credit_5h_threshold: 0.85,
      auto_reset_credit_7d_threshold: 0.95
    }
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="auto-reset-credit-5h-threshold"]').setValue('0')
    await wrapper.get('[data-testid="auto-reset-credit-5h-condition"]').setValue(false)
    await wrapper.get('[data-testid="auto-reset-credit-7d-threshold"]').setValue('100')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toMatchObject({
      auto_reset_credit_enabled: true,
      auto_reset_credit_5h_disabled: true,
      auto_reset_credit_7d_disabled: false,
      auto_reset_credit_5h_threshold: 0.85,
      auto_reset_credit_7d_threshold: 1
    })
    wrapper.unmount()
  })

  it('无历史阈值时取消勾选 5h 省略无效草稿，关闭总开关允许保存且切换账号同步勾选态', async () => {
    const account = buildOpenAIOAuthParentAccount()
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)
    await wrapper.get('[data-testid="auto-reset-credit-enabled"]').trigger('click')
    await wrapper.get('[data-testid="auto-reset-credit-5h-threshold"]').setValue('0')
    await wrapper.get('[data-testid="auto-reset-credit-5h-condition"]').setValue(false)
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const firstExtra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(firstExtra).toMatchObject({
      auto_reset_credit_enabled: true,
      auto_reset_credit_5h_disabled: true,
      auto_reset_credit_7d_disabled: false,
      auto_reset_credit_7d_threshold: 1
    })
    expect(firstExtra).not.toHaveProperty('auto_reset_credit_5h_threshold')

    // 关闭总开关后即使双条件都取消勾选也允许保存
    await wrapper.get('[data-testid="auto-reset-credit-7d-condition"]').setValue(false)
    await wrapper.get('[data-testid="auto-reset-credit-enabled"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).toHaveBeenCalledTimes(2)
    expect(updateAccountMock.mock.calls[1]?.[1]?.extra).toMatchObject({
      auto_reset_credit_enabled: false,
      auto_reset_credit_5h_disabled: true,
      auto_reset_credit_7d_disabled: true
    })

    // 切换回无 *_disabled 字段的存量账号时默认双选
    await wrapper.setProps({ account: { ...buildOpenAIOAuthParentAccount(), id: 88, extra: {} } })
    expect((wrapper.get('[data-testid="auto-reset-credit-5h-condition"]').element as HTMLInputElement).checked).toBe(true)
    expect((wrapper.get('[data-testid="auto-reset-credit-7d-condition"]').element as HTMLInputElement).checked).toBe(true)
    wrapper.unmount()
  })

  it('非 OpenAI OAuth 母账号即使残留历史自动用卡脏字段也不阻塞提交且剥离脏键', async () => {
    for (const account of [buildAccount(), buildOpenAISparkShadowAccount()]) {
      updateAccountMock.mockReset().mockResolvedValue(account)
      account.extra = {
        ...account.extra,
        auto_reset_credit_enabled: true,
        auto_reset_credit_5h_disabled: true,
        auto_reset_credit_7d_disabled: true,
        auto_reset_credit_5h_threshold: 0.8,
        auto_reset_credit_7d_threshold: 0.9,
        codex_auto_reset_credit_state: { status: 'available', available_count: 1 }
      }
      const wrapper = mountModal(account)
      await wrapper.get('form#edit-account-form').trigger('submit.prevent')
      expect(updateAccountMock).toHaveBeenCalledTimes(1)
      const submittedExtra = updateAccountMock.mock.calls[0]?.[1]?.extra
      expect(submittedExtra).not.toHaveProperty('auto_reset_credit_enabled')
      expect(submittedExtra).not.toHaveProperty('auto_reset_credit_5h_disabled')
      expect(submittedExtra).not.toHaveProperty('auto_reset_credit_7d_disabled')
      expect(submittedExtra).not.toHaveProperty('auto_reset_credit_5h_threshold')
      expect(submittedExtra).not.toHaveProperty('auto_reset_credit_7d_threshold')
      expect(submittedExtra).not.toHaveProperty('codex_auto_reset_credit_state')
      wrapper.unmount()
    }
  })
})

describe('EditAccountModal gemini explicit cache upstream switch', () => {
  function buildGeminiApiKeyAccount(credentials: Record<string, unknown>) {
    return {
      id: 21,
      name: 'Gemini upstream gateway',
      notes: '',
      platform: 'gemini',
      type: 'apikey',
      credentials: { api_key: 'sk-upstream', ...credentials },
      credentials_status: { has_api_key: true },
      extra: {},
      proxy_id: null,
      concurrency: 1,
      priority: 1,
      rate_multiplier: 1,
      status: 'active',
      group_ids: [],
      expires_at: null,
      auto_pause_on_expired: false
    } as any
  }

  beforeEach(() => {
    authIsSimpleMode.value = true
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
  })

  it('hides the switch for the official AI Studio address', () => {
    const wrapper = mountModal(buildGeminiApiKeyAccount({ base_url: 'https://generativelanguage.googleapis.com' }))
    expect(wrapper.find('[data-testid="explicit-cache-upstream-section"]').exists()).toBe(false)
  })

  it('loads and saves the switch and ttl limit for a custom upstream', async () => {
    const account = buildGeminiApiKeyAccount({
      base_url: 'https://upstream.example.com',
      explicit_cache_upstream: true,
      explicit_cache_upstream_max_ttl_seconds: 1800
    })
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    expect(wrapper.find('[data-testid="explicit-cache-upstream-section"]').exists()).toBe(true)
    expect(wrapper.get('[data-testid="explicit-cache-upstream-toggle"]').attributes('aria-checked')).toBe('true')
    const ttlInput = wrapper.get('[data-testid="explicit-cache-upstream-max-ttl"]')
    expect((ttlInput.element as HTMLInputElement).value).toBe('1800')

    await ttlInput.setValue('3600')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock.mock.calls[0]?.[1]?.credentials).toMatchObject({
      explicit_cache_upstream: true,
      explicit_cache_upstream_max_ttl_seconds: 3600
    })
  })

  it('removes both fields when the switch is turned off', async () => {
    const account = buildGeminiApiKeyAccount({
      base_url: 'https://upstream.example.com',
      explicit_cache_upstream: true,
      explicit_cache_upstream_max_ttl_seconds: 1800
    })
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    await wrapper.get('[data-testid="explicit-cache-upstream-toggle"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    const credentials = updateAccountMock.mock.calls[0]?.[1]?.credentials
    expect(credentials).not.toHaveProperty('explicit_cache_upstream')
    expect(credentials).not.toHaveProperty('explicit_cache_upstream_max_ttl_seconds')
  })
})

describe('EditAccountModal temp-unschedulable rule scope', () => {
  function buildAccountWithTempUnschedRules(rules: Array<Record<string, unknown>>) {
    const account = buildAccount()
    return {
      ...account,
      credentials: {
        ...account.credentials,
        temp_unschedulable_enabled: true,
        temp_unschedulable_rules: rules
      }
    } as any
  }

  const checkedScopes = (wrapper: ReturnType<typeof mountModal>) =>
    wrapper
      .findAll('[data-testid^="temp-unsched-scope-"][aria-checked="true"]')
      .map((radio) => radio.attributes('data-testid'))

  const savedRules = () =>
    updateAccountMock.mock.calls[0]?.[1]?.credentials?.temp_unschedulable_rules

  beforeEach(() => {
    authIsSimpleMode.value = true
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
  })

  it('shows rules without scope the way the backend treats them and keeps that on save', async () => {
    const account = buildAccountWithTempUnschedRules([
      { error_code: 401, keywords: ['unauthorized'], duration_minutes: 10 },
      { error_code: 503, keywords: ['unavailable'], duration_minutes: 30 }
    ])
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    expect(checkedScopes(wrapper)).toEqual(['temp-unsched-scope-account', 'temp-unsched-scope-model'])

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(savedRules().map((rule: { scope: string }) => rule.scope)).toEqual(['account', 'model'])
    wrapper.unmount()
  })

  it('respects an explicit scope and saves the card the operator picks', async () => {
    const account = buildAccountWithTempUnschedRules([
      { error_code: 401, keywords: ['unauthorized'], duration_minutes: 10, scope: 'model' },
      { error_code: 503, keywords: ['unavailable'], duration_minutes: 30, scope: ' Account ' }
    ])
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    expect(checkedScopes(wrapper)).toEqual(['temp-unsched-scope-model', 'temp-unsched-scope-account'])

    await wrapper.findAll('[data-testid="temp-unsched-scope-model"]')[1].trigger('click')
    expect(checkedScopes(wrapper)).toEqual(['temp-unsched-scope-model', 'temp-unsched-scope-model'])

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(savedRules().map((rule: { scope: string }) => rule.scope)).toEqual(['model', 'model'])
    wrapper.unmount()
  })

  it('defaults a newly added rule to model scope', async () => {
    const wrapper = mountModal(buildAccountWithTempUnschedRules([]))

    const addRule = wrapper
      .findAll('button')
      .find((button) => button.text().includes('admin.accounts.tempUnschedulable.addRule'))
    await addRule!.trigger('click')

    expect(checkedScopes(wrapper)).toEqual(['temp-unsched-scope-model'])
    wrapper.unmount()
  })
})

describe('EditAccountModal ollama_cloud regressions', () => {
  beforeEach(() => {
    resetPlatformCatalog()
    authIsSimpleMode.value = true
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
  })

  it('defaults missing api_protocol to adaptive and loads extra.allowed_models whitelist', async () => {
    const account = {
      ...buildAccount(),
      platform: 'ollama_cloud',
      type: 'apikey',
      credentials: {
        api_key: 'sk-ollama',
        account_mode: 'ollama_legacy'
      },
      extra: {
        allowed_models: ['qwen3.5:397b', 'gpt-oss:120b']
      }
    } as any
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    expect(wrapper.get('[data-testid="model-whitelist-value"]').text()).toBe('qwen3.5:397b,gpt-oss:120b')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const payload = updateAccountMock.mock.calls[0]?.[1]
    const submitted = payload?.credentials
    expect(submitted).toMatchObject({
      account_mode: 'ollama_legacy',
      api_protocol: 'adaptive',
      base_url: 'https://ollama.com/v1',
      model_mapping: {
        'qwen3.5:397b': 'qwen3.5:397b',
        'gpt-oss:120b': 'gpt-oss:120b'
      },
      api_base_urls: {
        chat_completions: 'https://ollama.com/v1',
        responses: 'https://ollama.com/v1',
        anthropic: 'https://ollama.com'
      }
    })
    expect(payload?.extra?.allowed_models).toBeUndefined()
    wrapper.unmount()
  })

  it('preserves custom base_url in chat_completions protocol and clears threshold override when switching to credits', async () => {
    const account = {
      ...buildAccount(),
      platform: 'ollama_cloud',
      type: 'apikey',
      credentials: {
        api_key: 'sk-ollama',
        account_mode: 'ollama_legacy',
        api_protocol: 'chat_completions',
        base_url: 'https://ollama-relay.internal/v1',
        account_scheduling_threshold: 85,
        model_mapping: { 'qwen3.5:397b': 'qwen3.5:397b' }
      },
      extra: {}
    } as any
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    const creditsBtn = wrapper
      .get('[data-testid="edit-generic-account-mode"]')
      .findAll('button')
      .find((btn) => btn.text().includes('admin.accounts.ollamaCloud.accountMode.credits'))
    expect(creditsBtn).toBeDefined()
    await creditsBtn!.trigger('click')
    await flushPromises()

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const submitted = updateAccountMock.mock.calls[0]?.[1]?.credentials
    expect(submitted).toMatchObject({
      account_mode: 'ollama_credits',
      api_protocol: 'chat_completions',
      base_url: 'https://ollama-relay.internal/v1',
      monthly_credit_usd: 60,
      account_scheduling_threshold: null
    })
    wrapper.unmount()
  })

  it('loads, toggles, and clears openai_ignore_default_service_tier_downgrade on OpenAI API key accounts', async () => {
    const account = {
      ...buildAccount(),
      platform: 'openai',
      type: 'apikey',
      credentials: {
        api_key: 'sk-relay',
        base_url: 'http://127.0.0.1:8080/v1'
      },
      extra: {
        openai_ignore_default_service_tier_downgrade: true
      }
    } as any
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(account)

    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="openai-ignore-default-service-tier-downgrade-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('true')
    expect(
      wrapper.find('[data-testid="openai-ignore-default-service-tier-downgrade-custom-base-url-hint"]').exists()
    ).toBe(false)

    await toggle.trigger('click')
    expect(toggle.attributes('aria-checked')).toBe('false')
    expect(
      wrapper.find('[data-testid="openai-ignore-default-service-tier-downgrade-custom-base-url-hint"]').exists()
    ).toBe(true)

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty(
      'openai_ignore_default_service_tier_downgrade'
    )
    wrapper.unmount()
  })

  it('enables openai_ignore_default_service_tier_downgrade and hides toggle on OpenAI OAuth', async () => {
    const apiKeyAccount = {
      ...buildAccount(),
      platform: 'openai',
      type: 'apikey',
      credentials: {
        api_key: 'sk-relay',
        base_url: 'https://codex-relay.example.com/v1'
      },
      extra: {}
    } as any
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset()
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
    updateAccountMock.mockResolvedValue(apiKeyAccount)

    const wrapper = mountModal(apiKeyAccount)
    expect(
      wrapper.find('[data-testid="openai-ignore-default-service-tier-downgrade-custom-base-url-hint"]').exists()
    ).toBe(true)
    await wrapper.get('[data-testid="openai-ignore-default-service-tier-downgrade-toggle"]').trigger('click')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(
      updateAccountMock.mock.calls[0]?.[1]?.extra?.openai_ignore_default_service_tier_downgrade
    ).toBe(true)
    wrapper.unmount()

    const oauthAccount = {
      ...buildAccount(),
      platform: 'openai',
      type: 'oauth',
      extra: {}
    } as any
    const oauthWrapper = mountModal(oauthAccount)
    expect(
      oauthWrapper.find('[data-testid="openai-ignore-default-service-tier-downgrade-toggle"]').exists()
    ).toBe(false)
    oauthWrapper.unmount()
  })

  it('切回官方地址时停用并清除中转档位设置', async () => {
    const account = {
      ...buildAccount(),
      platform: 'openai' as const,
      type: 'apikey' as const,
      credentials: { api_key: 'sk-test', base_url: 'https://relay.example/v1' },
      extra: { openai_ignore_default_service_tier_downgrade: true }
    }
    updateAccountMock.mockReset().mockResolvedValue(account)
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    const wrapper = mountModal(account)
    const toggle = wrapper.get('[data-testid="openai-ignore-default-service-tier-downgrade-toggle"]')
    expect(toggle.attributes('aria-checked')).toBe('true')
    await wrapper.get('input[placeholder="https://api.openai.com"]').setValue('https://api.openai.com/v1')
    expect(toggle.attributes('disabled')).toBeDefined()
    expect(toggle.attributes('aria-checked')).toBe('false')
    await wrapper.get('input[placeholder="https://api.openai.com"]').setValue('https://another-relay.example/v1')
    expect(toggle.attributes('disabled')).toBeUndefined()
    expect(toggle.attributes('aria-checked')).toBe('false')
    await wrapper.get('input[placeholder="https://api.openai.com"]').setValue('https://api.openai.com/v1')
    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).not.toHaveProperty(
      'openai_ignore_default_service_tier_downgrade'
    )
    wrapper.unmount()
  })

  it('resyncs openai_ignore_default_service_tier_downgrade when switching account prop while mounted', async () => {
    const enabledAccount = {
      ...buildAccount(),
      id: 101,
      platform: 'openai',
      type: 'apikey',
      credentials: { api_key: 'sk-1', base_url: 'http://127.0.0.1:8080/v1' },
      extra: { openai_ignore_default_service_tier_downgrade: true }
    } as any
    const disabledAccount = {
      ...buildAccount(),
      id: 102,
      platform: 'openai',
      type: 'apikey',
      credentials: { api_key: 'sk-2', base_url: 'https://api.openai.com' },
      extra: {}
    } as any

    const wrapper = mountModal(enabledAccount)
    expect(
      wrapper.get('[data-testid="openai-ignore-default-service-tier-downgrade-toggle"]').attributes('aria-checked')
    ).toBe('true')

    await wrapper.setProps({ account: disabledAccount })
    expect(
      wrapper.get('[data-testid="openai-ignore-default-service-tier-downgrade-toggle"]').attributes('aria-checked')
    ).toBe('false')
    wrapper.unmount()
  })
})

describe('EditAccountModal typesafe regressions', () => {
  beforeEach(() => {
    resetPlatformCatalog()
    authIsSimpleMode.value = true
    updateAccountMock.mockReset()
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
  })

  it('loads extra.allowed_models whitelist for typesafe accounts', async () => {
    const account = {
      ...buildAccount(),
      platform: 'typesafe',
      type: 'apikey',
      credentials: {
        api_key: 'ts-secret',
        base_url: 'https://api.typesafe.ai'
      },
      extra: {
        allowed_models: ['jev-1.16.0', 'clef-2']
      }
    } as any
    updateAccountMock.mockResolvedValue(account)
    const wrapper = mountModal(account)

    expect(wrapper.get('[data-testid="model-whitelist-value"]').text()).toBe('jev-1.16.0,clef-2')

    await wrapper.get('form#edit-account-form').trigger('submit.prevent')
    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const payload = updateAccountMock.mock.calls[0]?.[1]
    const submitted = payload?.credentials
    expect(submitted).toMatchObject({
      base_url: 'https://api.typesafe.ai',
      model_mapping: {
        'jev-1.16.0': 'jev-1.16.0',
        'clef-2': 'clef-2'
      }
    })
    expect(payload?.extra?.allowed_models).toBeUndefined()
    wrapper.unmount()
  })
})
