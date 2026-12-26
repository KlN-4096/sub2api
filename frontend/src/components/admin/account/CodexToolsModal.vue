<template>
  <BaseDialog :show="true" width="wide" :title="label('title')" :close-on-escape="!saving" :show-close-button="!saving" @close="emit('close')">
    <div class="space-y-4 text-sm">
      <p v-if="loading">{{ t('common.loading') }}</p>
      <template v-if="settings">
        <div class="space-y-1.5">
          <p class="font-medium">{{ label('targets', { count: eligible.length, total: settings.accounts.length }) }}</p>
          <p v-if="eligible.length" class="max-h-20 overflow-auto break-words text-gray-600 dark:text-dark-300">{{ names(eligible) }}</p>
          <p v-if="skipped.length" class="max-h-20 overflow-auto break-words text-amber-700 dark:text-amber-400">{{ label('skipped') }} {{ names(skipped) }}</p>
          <p v-if="eligible.some(a => a.stale)" class="text-amber-700 dark:text-amber-400">{{ label('stale') }}</p>
          <p v-if="eligible.some(a => !a.configured)" class="text-primary-600 dark:text-primary-400">{{ label('firstSave') }}</p>
        </div>
        <template v-if="eligible.length">
          <p class="text-xs leading-5 text-gray-500 dark:text-dark-300">{{ label('notice') }}</p>
          <div class="flex items-center gap-4">
            <span class="mr-auto font-medium">{{ label('selected', { count: selected.length, total: available.length }) }}</span>
            <button type="button" class="text-primary-600 dark:text-primary-400" :disabled="saving" @click="selected = [...available]">{{ label('all') }}</button>
            <button type="button" class="text-primary-600 dark:text-primary-400" :disabled="saving" @click="selected = []">{{ label('none') }}</button>
          </div>
          <div class="grid gap-3 sm:grid-cols-2">
            <fieldset v-for="section in sections" :key="section.key" :disabled="saving" class="rounded-lg border border-gray-200 p-3 dark:border-dark-600">
              <legend class="px-1 font-medium">
                <label class="flex cursor-pointer items-center gap-2">
                  <input
                    type="checkbox"
                    :checked="section.tools.every(n => selected.includes(n))"
                    :indeterminate="section.tools.some(n => selected.includes(n)) && !section.tools.every(n => selected.includes(n))"
                    @change="toggleSection(section.tools)"
                  />
                  {{ label(`sections.${section.key}`) }}
                </label>
              </legend>
              <label v-for="name in section.tools" :key="name" class="flex cursor-pointer items-start gap-2 rounded px-1 py-1.5 hover:bg-gray-50 dark:hover:bg-dark-700">
                <input v-model="selected" class="mt-0.5" type="checkbox" :value="name" />
                <span>{{ label(`features.${name}`) }}</span>
              </label>
            </fieldset>
          </div>
          <label v-if="mixed" class="flex items-start gap-2 text-amber-700 dark:text-amber-400">
            <input v-model="confirmReplace" type="checkbox" class="mt-0.5" :disabled="saving" />
            {{ label('mixed') }}
          </label>
        </template>
        <details v-if="settings.recent.length" class="border-t pt-3 dark:border-dark-600">
          <summary class="cursor-pointer">{{ label('history') }}</summary>
          <ul class="mt-2 space-y-2 text-xs text-gray-500 dark:text-dark-300">
            <li v-for="(row, i) in settings.recent" :key="i" class="break-words">
              {{ formatDateTime(row.created_at) }} · {{ label('actor', { user: row.user_id, key: row.key_id }) }} ·
              {{ label(`features.${knownTool(row.tool)}`) }} · {{ label(`statuses.${row.status}`) }}
            </li>
          </ul>
        </details>
      </template>
      <p v-if="error" role="alert" class="text-red-600 dark:text-red-400">{{ error }}</p>
    </div>
    <template #footer>
      <div class="flex flex-wrap justify-end gap-2">
        <button type="button" class="btn btn-secondary" :disabled="saving" @click="emit('close')">{{ t('common.cancel') }}</button>
        <button
          v-if="eligible.length || canRevoke"
          type="button"
          class="btn"
          :class="selected.length ? 'btn-primary' : 'btn-danger'"
          :disabled="saving || (mixed && !confirmReplace)"
          @click="save"
        >
          {{ label(selected.length ? 'save' : 'disable', { count: eligible.length || 1 }) }}
        </button>
      </div>
    </template>
  </BaseDialog>
  <TotpStepUpDialog :controller="stepUp" />
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { adminAPI } from '@/api/admin'
import type { CodexToolSettings } from '@/api/admin/accounts'
import BaseDialog from '@/components/common/BaseDialog.vue'
import TotpStepUpDialog from '@/components/auth/TotpStepUpDialog.vue'
import { isStepUpBlocked, isStepUpCancelled, stepUpBlockReason, useStepUp } from '@/composables/useStepUp'
import { useAppStore } from '@/stores/app'
import { formatDateTime } from '@/utils/format'

const props = defineProps<{ accountIds: number[] }>()
const emit = defineEmits<{ close: [] }>()
const { t } = useI18n()
const app = useAppStore()
const stepUp = useStepUp()
const loading = ref(true)
const saving = ref(false)
const error = ref('')
const settings = ref<CodexToolSettings>()
const selected = ref<string[]>([])
const confirmReplace = ref(false)
const label = (key: string, values: Record<string, number> = {}) => t(`admin.accounts.codexTools.${key}`, values)
const eligible = computed(() => settings.value?.accounts.filter(a => a.eligible) ?? [])
const skipped = computed(() => settings.value?.accounts.filter(a => !a.eligible) ?? [])
const canRevoke = computed(() => props.accountIds.length === 1 && skipped.value[0]?.stale)
const available = computed(() => settings.value?.available ?? [])
const sections = computed(() => ['chatgpt_space', 'sites', 'sound', 'video_understanding']
  .map(key => ({ key, tools: available.value.filter(name => name.startsWith(key + '_')) }))
  .filter(section => section.tools.length))
const mixed = computed(() => eligible.value.length > 1 && available.value.some(name =>
  eligible.value.some(a => a.tools.includes(name)) && !eligible.value.every(a => a.tools.includes(name))
))

function names(rows: CodexToolSettings['accounts']) {
  return rows.map(a => `${a.name} (#${a.id})`).join(' · ')
}

function knownTool(name: string) {
  return available.value.includes(name) || name === 'list_my_resources' ? name : 'unsupported'
}

function toggleSection(tools: string[]) {
  const all = tools.every(n => selected.value.includes(n))
  selected.value = available.value.filter(n => tools.includes(n) ? !all : selected.value.includes(n))
}

onMounted(async () => {
  try {
    if (props.accountIds.length > 500) {
      error.value = label('tooMany')
      return
    }
    settings.value = await adminAPI.accounts.getCodexTools(props.accountIds)
    selected.value = available.value.filter(name => eligible.value.length && eligible.value.every(a => a.tools.includes(name)))
  } catch {
    error.value = label('loadFailed')
  } finally {
    loading.value = false
  }
})

async function save() {
  const ids = canRevoke.value ? props.accountIds : eligible.value.map(a => a.id)
  const tools = [...selected.value]
  saving.value = true
  error.value = ''
  try {
    await stepUp.run(() => adminAPI.accounts.setCodexTools(ids, tools))
    app.showSuccess(label('saved'))
    emit('close')
  } catch (err) {
    if (isStepUpCancelled(err)) return
    error.value = isStepUpBlocked(err)
      ? t(stepUpBlockReason(err) === 'STEP_UP_ADMIN_API_KEY_FORBIDDEN' ? 'stepUp.adminApiKeyForbidden' : 'stepUp.notEnabled')
      : label('saveFailed')
  } finally {
    saving.value = false
  }
}
</script>
