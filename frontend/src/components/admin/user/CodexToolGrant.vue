<template>
  <div class="mt-3 border-t border-gray-100 pt-2 text-xs dark:border-dark-600">
    <button
      type="button"
      class="font-medium text-primary-600 dark:text-primary-400"
      :aria-expanded="expanded"
      :disabled="busy"
      @click="toggle"
    >
      {{ expanded ? '▾' : '▸' }} {{ t('admin.users.codexTools.title') }}
    </button>
    <div v-if="expanded && settings" class="mt-3 space-y-3">
      <p class="leading-5 text-gray-500 dark:text-dark-300">{{ t('admin.users.codexTools.notice') }}</p>
      <p v-if="settings.stale" class="text-amber-600">{{ t('admin.users.codexTools.stale') }}</p>
      <p v-if="!settings.accounts.length" class="text-gray-500">{{ t('admin.users.codexTools.none') }}</p>
      <label v-else class="block">
        {{ t('admin.users.codexTools.account') }}
        <select v-model.number="account" class="input mt-1" :disabled="busy" @change="selected = []">
          <option :value="0">{{ t('admin.users.codexTools.disabled') }}</option>
          <option v-for="item in settings.accounts" :key="item.id" :value="item.id">
            {{ item.name }} (#{{ item.id }})
          </option>
        </select>
      </label>
      <fieldset v-if="account" :disabled="busy" class="grid gap-2 sm:grid-cols-2">
        <label v-for="name in settings.available" :key="name" class="flex min-w-0 items-center gap-2">
          <input v-model="selected" type="checkbox" :value="name" />
          <code class="break-all">{{ name }}</code>
        </label>
      </fieldset>
      <div class="flex items-center gap-3">
        <button
          v-if="account"
          type="button"
          class="btn btn-primary btn-sm"
          :disabled="busy || !selected.length"
          @click="save(account, selected)"
        >
          {{ t('admin.users.codexTools.save') }}
        </button>
        <button
          v-if="settings.account_id || settings.stale"
          type="button"
          class="text-red-600"
          :disabled="busy"
          @click="save(0, [])"
        >
          {{ t('admin.users.codexTools.revoke') }}
        </button>
      </div>
      <details v-if="settings.recent.length">
        <summary class="cursor-pointer">{{ t('admin.users.codexTools.history') }}</summary>
        <ul class="mt-2 space-y-1 text-gray-500 dark:text-dark-300">
          <li v-for="(row, i) in settings.recent" :key="i" class="break-all">
            {{ formatDateTime(row.created_at) }} · #{{ row.user_id }} → #{{ row.account_id }} ·
            {{ row.tool }} · {{ row.status }}
          </li>
        </ul>
      </details>
    </div>
    <p v-if="error" role="alert" class="mt-2 text-red-600">{{ error }}</p>
  </div>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { adminAPI } from '@/api/admin'
import type { CodexToolSettings } from '@/api/admin/apiKeys'
import { useAppStore } from '@/stores/app'
import { formatDateTime } from '@/utils/format'

const props = defineProps<{ apiKeyId: number }>()
const { t } = useI18n()
const app = useAppStore()
const expanded = ref(false)
const busy = ref(false)
const error = ref('')
const settings = ref<CodexToolSettings>()
const account = ref(0)
const selected = ref<string[]>([])

async function toggle() {
  if (expanded.value) {
    expanded.value = false
    error.value = ''
    return
  }
  busy.value = true
  error.value = ''
  try {
    const data = await adminAPI.apiKeys.getCodexTools(props.apiKeyId)
    settings.value = data
    account.value = data.account_id
    selected.value = data.tools.filter((name) => data.available.includes(name))
    expanded.value = true
  } catch {
    error.value = t('admin.users.codexTools.loadFailed')
  } finally {
    busy.value = false
  }
}

async function save(id: number, tools: string[]) {
  busy.value = true
  error.value = ''
  try {
    await adminAPI.apiKeys.setCodexTools(props.apiKeyId, id, tools)
    expanded.value = false
    app.showSuccess(t('admin.users.codexTools.saved'))
  } catch {
    error.value = t('admin.users.codexTools.saveFailed')
  } finally {
    busy.value = false
  }
}
</script>
