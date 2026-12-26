import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import CodexToolsModal from '../CodexToolsModal.vue'
import CodexToolRouteModal from '../../group/CodexToolRouteModal.vue'
import zh from '@/i18n/locales/zh/admin/accounts'
import en from '@/i18n/locales/en/admin/accounts'

const { get, save, route, pin } = vi.hoisted(() => ({ get: vi.fn(), save: vi.fn(), route: vi.fn(), pin: vi.fn() }))
vi.mock('@/api/admin', () => ({ adminAPI: {
  accounts: { getCodexTools: get, setCodexTools: save },
  groups: { getCodexToolRoute: route, setCodexToolRoute: pin }
} }))
vi.mock('@/stores/app', () => ({ useAppStore: () => ({ showSuccess: vi.fn() }) }))
vi.mock('@/components/auth/TotpStepUpDialog.vue', () => ({
  default: { name: 'TotpStepUpDialog', props: ['controller'], template: '<span />' }
}))
vi.mock('@/utils/format', () => ({ formatDateTime: (value: string) => value }))
vi.mock('vue-i18n', () => ({ useI18n: () => ({ t: (key: string) => {
  const features = zh.accounts.codexTools.features
  const name = key.split('.').pop() as keyof typeof features
  return features[name] ?? key
} }) }))

const global = { stubs: { BaseDialog: { template: '<div><slot /><slot name="footer" /></div>' } } }
const available = ['sites_get_site', 'sites_create_site']
const first = { id: 1, name: 'First', eligible: true, configured: false, stale: false, tools: available }
const second = { ...first, id: 2, name: 'Second', configured: true, tools: ['sites_get_site'] }

describe('Codex tools', () => {
  beforeEach(() => vi.clearAllMocks())

  it('preselects new settings without writing and uses functional labels', async () => {
    get.mockResolvedValue({ accounts: [first], available, recent: [] })
    const wrapper = mount(CodexToolsModal, { global, props: { accountIds: [1] } })
    await flushPromises()
    expect(get).toHaveBeenCalledWith([1])
    expect(save).not.toHaveBeenCalled()
    expect(wrapper.text()).toContain('查看网站项目信息')
    expect(wrapper.text()).not.toContain('sites_get_site')
    expect(wrapper.findAll('input:checked')).toHaveLength(3)
    await wrapper.get('legend input').setValue(false)
    await wrapper.get('button.btn-danger').trigger('click')
    await flushPromises()
    expect(save).toHaveBeenCalledWith([1], [])
    expect(wrapper.emitted('close')).toHaveLength(1)
    wrapper.unmount()
  })

  it('requires confirmation for mixed settings and skips ineligible accounts', async () => {
    get.mockResolvedValue({ accounts: [first, second, { ...first, id: 3, name: 'Skipped', eligible: false }], available, recent: [] })
    const wrapper = mount(CodexToolsModal, { global, props: { accountIds: [1, 2, 3] } })
    await flushPromises()
    expect(wrapper.text()).toContain('Skipped')
    expect(wrapper.findAll('input:checked')).toHaveLength(1)
    const submit = wrapper.get('button.btn-primary')
    expect(submit.attributes('disabled')).toBeDefined()
    await wrapper.get('input[value="sites_create_site"]').setValue(true)
    await wrapper.get('label.text-amber-700 input').setValue(true)
    await submit.trigger('click')
    await flushPromises()
    expect(save).toHaveBeenCalledWith([1, 2], available)
    wrapper.unmount()
  })

  it('keeps a disabled account off and handles step-up cancellation', async () => {
    get.mockResolvedValue({ accounts: [{ ...second, tools: [] }], available, recent: [] })
    save.mockRejectedValueOnce({ reason: 'STEP_UP_REQUIRED' })
    const wrapper = mount(CodexToolsModal, { global, props: { accountIds: [2] } })
    await flushPromises()
    expect(wrapper.findAll('input:checked')).toHaveLength(0)
    await wrapper.get('legend input').setValue(true)
    await wrapper.get('button.btn-primary').trigger('click')
    await flushPromises()
    const stepUp = wrapper.findComponent({ name: 'TotpStepUpDialog' }).props('controller')
    expect(stepUp.visible.value).toBe(true)
    stepUp.onCancel()
    await flushPromises()
    expect(save).toHaveBeenCalledTimes(1)
    expect(wrapper.emitted('close')).toBeUndefined()
    expect(wrapper.find('[role="alert"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it.each([[0, 1], [1, 0], [-1, 0]])('requires an explicit choice on a stale pin, loads %s and saves %s', async (from, to) => {
    route.mockResolvedValue({ account_id: from, accounts: [first], stale: from === -1 })
    const wrapper = mount(CodexToolRouteModal, { global, props: { group: { id: 12, name: 'Pro' } } })
    await flushPromises()
    const submit = wrapper.get('button.btn-primary')
    expect(wrapper.get('select').element.value).toBe(String(from))
    if (from === -1) expect(submit.attributes('disabled')).toBeDefined()
    await wrapper.get('select').setValue(to)
    await submit.trigger('click')
    await flushPromises()
    expect(pin).toHaveBeenCalledWith(12, to)
    wrapper.unmount()
  })

  it('labels all 15 features plus local history entries in both languages', () => {
    const features = Object.keys(zh.accounts.codexTools.features)
    expect(features).toHaveLength(17)
    expect(Object.keys(en.accounts.codexTools.features)).toEqual(features)
  })
})
