import { flushPromises, mount } from '@vue/test-utils'
import { describe, expect, it, vi } from 'vitest'
import CodexToolGrant from '../CodexToolGrant.vue'

const { get, save } = vi.hoisted(() => ({ get: vi.fn(), save: vi.fn() }))
vi.mock('@/api/admin', () => ({ adminAPI: { apiKeys: { getCodexTools: get, setCodexTools: save } } }))
vi.mock('@/stores/app', () => ({ useAppStore: () => ({ showSuccess: vi.fn() }) }))
vi.mock('@/utils/format', () => ({ formatDateTime: (value: string) => value }))
vi.mock('vue-i18n', () => ({ useI18n: () => ({ t: (key: string) => key }) }))

describe('CodexToolGrant', () => {
  it('loads on demand, clears selections when rebinding and explicitly revokes', async () => {
    get.mockResolvedValue({
      accounts: [{ id: 1, name: 'First' }, { id: 2, name: 'Second' }],
      available: ['sites_get_site', 'sites_create_site'], account_id: 1,
      tools: ['sites_get_site'], stale: false, recent: []
    })
    const wrapper = mount(CodexToolGrant, { props: { apiKeyId: 22 } })
    expect(get).not.toHaveBeenCalled()
    await wrapper.get('button').trigger('click')
    await flushPromises()
    expect(get).toHaveBeenCalledWith(22)
    const boxes = wrapper.findAll<HTMLInputElement>('input')
    expect(boxes[0].element.checked).toBe(true)
    await wrapper.get('select').setValue(2)
    expect(boxes[0].element.checked).toBe(false)
    const submit = wrapper.get('button.btn-primary')
    expect(submit.attributes('disabled')).toBeDefined()
    await boxes[1].setValue(true)
    await submit.trigger('click')
    await flushPromises()
    expect(save).toHaveBeenCalledWith(22, 2, ['sites_create_site'])
    await wrapper.get('button').trigger('click')
    await flushPromises()
    await wrapper.get('button.text-red-600').trigger('click')
    expect(save).toHaveBeenLastCalledWith(22, 0, [])
    wrapper.unmount()
  })
})
